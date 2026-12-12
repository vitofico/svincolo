use super::{Caller, Fault, Metadata, Snapshot, Surface, locality_fault};
use crate::config::{Route, format_revision};
use axum::{
    body::Body,
    http::{HeaderValue, Uri, header},
    response::Response,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MAX_MODELS: usize = 128;
const BAD_PAGE: Fault = Fault::local(
    400,
    "invalid_catalog_page",
    "Use one limit from 1 to 128 and at most one visible after_id or before_id.",
);

fn visible(
    name: &str,
    route: &Route,
    caller: Option<&Caller>,
    surface: Surface,
    local_only: bool,
    require_local: bool,
) -> bool {
    route.discover
        && locality_fault(route, local_only, require_local).is_none()
        && route.surfaces.iter().any(|&offered| {
            (offered == Surface::Messages) == (surface == Surface::Messages)
                && caller.is_none_or(|c| c.permits_surface(name, offered))
        })
}

fn model(name: &str, route: &Route, caller: Option<&Caller>) -> Value {
    let mut surfaces = serde_json::Map::new();
    let mut capabilities = serde_json::Map::new();
    for &surface in &route.surfaces {
        if caller.is_none_or(|c| c.permits_surface(name, surface)) {
            surfaces.insert(surface.as_str().to_owned(), route.mode(surface).into());
            capabilities.insert(surface.as_str().to_owned(), route.capability_row(surface));
        }
    }
    let embedding = route
        .embedding
        .as_ref()
        .filter(|_| surfaces.contains_key("embeddings"));
    let mut data = json!({
        "id":name,
        "object":"model",
        "type":"model",
        "created":0,
        "created_at":"1970-01-01T00:00:00Z",
        "display_name":name,
        "owned_by":route.upstream.provider,
        "provider":route.upstream.provider,
        "upstream_model":route.upstream_model,
        "locality":route.locality.as_str(),
        "surfaces":surfaces,
        "route_revision":route.revision,
        "capabilities":capabilities,
        "capability_revision":route.capability_revision,
    });
    if let Some(embedding) = embedding {
        data["embedding"] = json!(embedding);
    }
    data
}

struct Page {
    start: usize,
    end: usize,
    backwards: bool,
    more: bool,
}

fn page(uri: &Uri, routes: &[(&String, &Route)]) -> Result<Page, Fault> {
    let mut cursor = None;
    let mut limit = None;
    if let Some(query) = uri.query() {
        let mut url = reqwest::Url::parse("http://localhost/").expect("fixed URL");
        url.set_query(Some(query));
        for (key, value) in url.query_pairs() {
            match key.as_ref() {
                "limit" if limit.is_none() => {
                    let n = value.parse::<usize>().map_err(|_| BAD_PAGE)?;
                    if !(1..=MAX_MODELS).contains(&n) {
                        return Err(BAD_PAGE);
                    }
                    limit = Some(n);
                }
                "after_id" | "before_id" if cursor.is_none() => {
                    let i = routes
                        .binary_search_by(|(name, _)| name.as_str().cmp(&value))
                        .map_err(|_| BAD_PAGE)?;
                    cursor = Some((key == "before_id", i));
                }
                "limit" | "after_id" | "before_id" => return Err(BAD_PAGE),
                _ => {} // Preserve provider SDK query extensions.
            }
        }
    }
    let limit = limit.unwrap_or(MAX_MODELS);
    if let Some((true, end)) = cursor {
        let start = end.saturating_sub(limit);
        Ok(Page {
            start,
            end,
            backwards: true,
            more: start != 0,
        })
    } else {
        let start = cursor.map_or(0, |(_, i)| i + 1);
        let end = routes.len().min(start + limit);
        Ok(Page {
            start,
            end,
            backwards: false,
            more: end < routes.len(),
        })
    }
}

fn model_id(raw: &str) -> Option<String> {
    if raw.is_empty()
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-:%".contains(&b))
    {
        return None;
    }
    let mut url = reqwest::Url::parse("http://localhost/").expect("fixed URL");
    url.set_query(Some(&format!("id={raw}")));
    url.query_pairs()
        .next()
        .map(|(_, value)| value.into_owned())
}

pub(super) fn catalog(
    snapshot: &Snapshot,
    caller: Option<&Caller>,
    surface: Surface,
    require_local: bool,
    meta: &Metadata<'_>,
    uri: &Uri,
) -> Response {
    // Reload can cancel cloud dispatch before publishing the local-only config.
    let local_only = snapshot.cloud.is_cancelled();
    let eligible = |name: &str, route: &Route| {
        visible(name, route, caller, surface, local_only, require_local)
    };
    if let Some((_, raw)) = uri.path().split_once("/models/") {
        if let Some(id) = model_id(raw)
            && let Some(route) = snapshot.config.routes.get(&id)
            && eligible(&id, route)
        {
            return response(model(&id, route, caller), &route.revision, meta);
        }
        return meta.error(Fault::local(404, "model_not_found", "Model unavailable."));
    }
    let routes: Vec<_> = snapshot
        .config
        .routes
        .iter()
        .filter(|(name, route)| eligible(name, route))
        .collect();
    let page = match page(uri, &routes) {
        Ok(page) => page,
        Err(fault) => return meta.error(fault),
    };
    let mut digest = Sha256::new();
    digest.update(surface.as_str());
    digest.update([u8::from(local_only)]);
    for (name, route) in &routes {
        digest.update(route.revision.as_bytes());
        digest.update(route.capability_revision.as_bytes());
        for &offered in &route.surfaces {
            digest.update([u8::from(
                caller.is_none_or(|c| c.permits_surface(name, offered)),
            )]);
        }
    }
    let revision = format_revision(digest.finalize().into());
    let data: Vec<_> = routes[page.start..page.end]
        .iter()
        .map(|(name, route)| model(name, route, caller))
        .collect();
    let first = data.first().map(|v| &v["id"]);
    let last = data.last().map(|v| &v["id"]);
    let mut body = json!({
        "object":"list",
        "svincolo":{
            "version":env!("CARGO_PKG_VERSION"),
            "build_revision":crate::BUILD_REVISION,
            "api_version":1,
            "revision":revision,
            "local_only":local_only,
            "partial":page.more,
            "pagination_version":1,
        }
    });
    if page.more {
        if page.backwards {
            body["svincolo"]["previous_before_id"] = json!(first);
        } else {
            body["svincolo"]["next_after_id"] = json!(last);
        }
    }
    if surface == Surface::Messages {
        body["first_id"] = json!(first);
        body["last_id"] = json!(last);
        body["has_more"] = json!(page.more);
    }
    body["data"] = Value::Array(data);
    response(body, &revision, meta)
}

fn response(body: Value, revision: &str, meta: &Metadata<'_>) -> Response {
    let mut response = Response::new(Body::from(body.to_string()));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        "x-svincolo-revision",
        HeaderValue::from_str(revision).expect("hex digest header"),
    );
    meta.write_headers(headers, "router", "false");
    response
}

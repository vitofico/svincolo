//! All diagnostics compile the actual file snapshot. None constructs a network client.
use crate::{
    config::{Caller, Config, Locality, Surface},
    managed, model,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    ffi::OsString,
    io::{self, Read},
    path::PathBuf,
};

struct Options {
    path: PathBuf,
    caller: Option<String>,
    no_retry: bool,
    json: bool,
}

impl Options {
    fn parse(command: &str, args: &[OsString]) -> Result<Self, (u8, String)> {
        let usage = || (64, crate::USAGE.to_owned());
        let mut path = None;
        let mut caller = None;
        let mut json = false;
        let mut no_retry = false;
        let mut args = args.iter();
        while let Some(flag) = args.next() {
            match flag.to_str() {
                Some("--config") if path.is_none() => {
                    path = Some(PathBuf::from(args.next().ok_or_else(usage)?))
                }
                Some("--caller") if command == "plan" && caller.is_none() => {
                    caller = Some(
                        args.next()
                            .and_then(|v| v.to_str())
                            .ok_or_else(usage)?
                            .to_owned(),
                    )
                }
                Some("--no-retry") if command == "plan" && !no_retry => no_retry = true,
                Some("--json") if !json => json = true,
                _ => return Err(usage()),
            }
        }
        let path = path
            .or_else(|| env::var_os("SVINCOLO_CONFIG").map(PathBuf::from))
            .ok_or_else(usage)?;
        Ok(Self {
            path,
            caller,
            no_retry,
            json,
        })
    }
}

pub fn run(command: &str, args: &[OsString]) -> Result<(), (u8, String)> {
    let opts = Options::parse(command, args)?;
    let result = run_checked(command, &opts);
    if let Err((code, message)) = &result
        && opts.json
    {
        println!("{}", json!({"ok":false,"error":message,"exit":code}));
    }
    result
}

fn run_checked(command: &str, opts: &Options) -> Result<(), (u8, String)> {
    let (mut config, inputs) = Config::load_snapshot(&opts.path).map_err(|error| (78, error))?;
    if !config.chat_fallbacks.is_empty() && env::var_os("SVINCOLO_DATABASE_URL").is_none() {
        config.warnings.push(
            "server.chat_fallbacks needs SVINCOLO_DATABASE_URL. The router does not start without it"
                .into(),
        );
    }
    if !opts.json {
        config.print_warnings();
    }
    match command {
        "check" => {
            let digest = inputs.digest(&opts.path);
            let fallbacks: BTreeMap<_, _> = config
                .chat_fallbacks
                .keys()
                .filter_map(|name| Some((name, fallback(&config, name)?)))
                .collect();
            if opts.json {
                println!(
                    "{}",
                    json!({
                        "ok":true,"config_sha256":digest,"build_revision":crate::BUILD_REVISION,
                        "routes":config.routes.len(),"callers":config.callers.len(),
                        "disabled_routes":config.disabled_routes,"warnings":config.warnings,
                        "chat_fallbacks":fallbacks,"local_only":config.local_only,
                        "drain_delay_s":config.drain_delay_s,"grace_s":config.grace_s,
                        "max_body_bytes":config.max_body_bytes,"max_buffered_bytes":config.max_buffered_bytes,
                        "max_in_flight":config.max_in_flight,
                    })
                );
            } else {
                println!(
                    "OK · {} enabled routes, {} disabled, {} callers",
                    config.routes.len(),
                    config.disabled_routes.len(),
                    config.callers.len()
                );
                for (name, target) in fallbacks {
                    println!("chat fallback {name} -> {}", describe(&target));
                }
                println!(
                    "config_sha256 {}",
                    digest.expect("configuration input digest")
                );
            }
        }
        "matrix" => matrix(&config, opts.json),
        "plan" => {
            let mut input = Vec::new();
            io::stdin()
                .take(config.max_body_bytes as u64 + 1)
                .read_to_end(&mut input)
                .map_err(|_| (65, "failed to read the chat request".to_owned()))?;
            let result = plan(&config, opts, &input).map_err(|message| (65, message.to_owned()))?;
            if opts.json {
                println!("{result}");
            } else {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&result).expect("serializable plan")
                );
            }
        }
        _ => unreachable!("command selected by CLI"),
    }
    Ok(())
}

/// The second destination that durable Managed Chat may use for a route.
fn fallback(config: &Config, name: &str) -> Option<Value> {
    let target = config.chat_fallbacks.get(name)?;
    let route = config.routes.get(target)?;
    Some(json!({"route":target,"provider":route.upstream.provider,
        "upstream_model":route.upstream_model}))
}

fn describe(fallback: &Value) -> String {
    let field = |name: &str| fallback[name].as_str().unwrap_or_default();
    format!(
        "{} ({}, {})",
        field("route"),
        field("provider"),
        field("upstream_model")
    )
}

fn matrix(config: &Config, json_output: bool) {
    let mut rows = Vec::new();
    let has_fallbacks = !config.chat_fallbacks.is_empty();
    if !json_output {
        let extra = if has_fallbacks { "\tfallback" } else { "" };
        println!("caller\troute\tapi\tmode\tlocality\tmodel\tpermitted\tcallable\tvisible{extra}");
    }
    let callers = config
        .callers
        .iter()
        .map(Some)
        .chain(config.callers.is_empty().then_some(None));
    for caller in callers {
        let app = caller.map_or("anonymous", |c: &Caller| c.name.as_str());
        for (name, route) in &config.routes {
            for &surface in &route.surfaces {
                let allowed = caller.is_none_or(|c| c.permits_surface(name, surface));
                let local = route.locality == Locality::Local;
                let callable = allowed && (!config.local_only || local);
                let visible = callable && route.discover;
                let mode = route.mode(surface);
                let model = &route.upstream_model;
                let locality = route.locality.as_str();
                let api = surface.as_str();
                let standby = fallback(config, name).filter(|_| surface == Surface::Chat);
                if json_output {
                    let mut row = json!({"caller":app,"route":name,"api":api,"mode":mode,
                        "locality":locality,"upstream_model":model,"provider":route.upstream.provider,
                        "permitted":allowed,"callable":callable,"visible":visible,
                        "capabilities":route.capability_row(surface),"route_revision":route.revision});
                    if let Some(standby) = standby {
                        row["fallback"] = standby;
                    }
                    rows.push(row);
                } else {
                    let extra = match standby {
                        Some(standby) => format!("\t{}", describe(&standby)),
                        None if has_fallbacks => "\t-".into(),
                        None => String::new(),
                    };
                    println!(
                        "{app}\t{name}\t{api}\t{mode}\t{locality}\t{model}\t{allowed}\t{callable}\t{visible}{extra}"
                    );
                }
            }
        }
    }
    if json_output {
        println!(
            "{}",
            json!({"ok":true,"rows":rows,"disabled_routes":config.disabled_routes,"warnings":config.warnings})
        );
    } else {
        for name in &config.disabled_routes {
            eprintln!("disabled route: {name}");
        }
    }
}

fn plan(config: &Config, opts: &Options, bytes: &[u8]) -> Result<Value, &'static str> {
    if bytes.len() > config.max_body_bytes {
        return Err("Chat input exceeds max_body_bytes.");
    }
    let caller = match &opts.caller {
        None if config.callers.is_empty() => None,
        None => return Err("Specify --caller NAME for this configuration."),
        Some(app) => Some(
            config
                .callers
                .iter()
                .find(|c| &c.name == app)
                .ok_or("Unknown caller.")?,
        ),
    };
    let requested = model::read_model(bytes)
        .map_err(|_| "Expected one top-level model in a JSON chat request.")?;
    let route = config
        .routes
        .get(&requested.name)
        .ok_or("No such enabled route.")?;
    if caller.is_some_and(|c| !c.permits_surface(&requested.name, Surface::Chat)) {
        return Err("Caller cannot use this chat route.");
    }
    if config.local_only && route.locality == Locality::Cloud {
        return Err("Cloud routes are unavailable under local_only.");
    }
    if !route.surfaces.contains(&Surface::Chat) {
        return Err("The requested route has no chat surface.");
    }
    let mut result = if let Some(settings) = &route.managed {
        if config.max_buffered_bytes.saturating_sub(bytes.len())
            < managed::WORK_RESERVATION as usize
        {
            return Err("The body and managed work exceed max_buffered_bytes.");
        }
        let prepared =
            managed::prepare(bytes, &route.upstream_model, settings).map_err(|e| e.message)?;
        prepared.plan(opts.no_retry || route.upstream.max_concurrent_retries == Some(0))
    } else {
        if route.upstream_model != requested.name
            && bytes.len() - requested.span.len() + route.upstream_model.len() + 2
                > config.max_body_bytes
        {
            return Err("The rewritten request exceeds max_body_bytes.");
        }
        json!({"api":"chat","modes":["raw"],"max_attempts":1,"dropped_params":[]})
    };
    // The request header that forbids retries also forbids a second provider.
    if !opts.no_retry
        && let Some(standby) = fallback(config, &requested.name)
    {
        result["fallback"] = standby;
    }
    result["ok"] = true.into();
    result["route"] = requested.name.into();
    result["route_revision"] = json!(route.revision);
    result["provider"] = json!(route.upstream.provider);
    result["upstream_model"] = json!(route.upstream_model);
    result["locality"] = route.locality.as_str().into();
    Ok(result)
}

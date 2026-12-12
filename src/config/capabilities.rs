use super::{
    Auth, CompatibleProfile, ManagedDialect, Route, RouteConfig, StructuredMode, Surface,
    UpstreamKind, valid_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) struct ProviderProfile {
    pub auth: Auth,
    pub raw: &'static [Surface],
    pub managed: Option<ManagedDialect>,
    pub modes: &'static [StructuredMode],
}

impl ProviderProfile {
    pub fn for_kind(
        kind: UpstreamKind,
        profile: Option<CompatibleProfile>,
        has_key: bool,
        location: &str,
    ) -> Result<Self, String> {
        use StructuredMode::{Native, Prompt};
        use Surface::*;
        const OPENAI: &[Surface] = &[Chat, Responses, Embeddings, Transcriptions, Images];
        let (raw, managed, auth) = match (kind, profile) {
            (UpstreamKind::OpenaiCompatible, compatible) => (
                OPENAI,
                compatible.map(|CompatibleProfile::Prompt| ManagedDialect::Compatible),
                if has_key { Auth::Bearer } else { Auth::None },
            ),
            (_, Some(_)) => {
                return Err(format!(
                    "{location}.managed_profile requires openai_compatible"
                ));
            }
            (UpstreamKind::Anthropic, None) => (
                &[Messages][..],
                Some(ManagedDialect::Anthropic),
                Auth::XApiKey,
            ),
            (UpstreamKind::Openai, None) => (OPENAI, Some(ManagedDialect::Openai), Auth::Bearer),
            (UpstreamKind::Ollama, None) => (
                &[Chat, Responses, Embeddings, Transcriptions][..],
                Some(ManagedDialect::Ollama),
                Auth::None,
            ),
        };
        let modes = match managed {
            Some(ManagedDialect::Anthropic | ManagedDialect::Openai) => &[Native, Prompt][..],
            Some(ManagedDialect::Ollama | ManagedDialect::Compatible) => &[Prompt][..],
            None => &[][..],
        };
        Ok(Self {
            raw,
            managed,
            auth,
            modes,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Vision,
    Tools,
    Streaming,
    StructuredOutput,
    Stateful,
    HostedTools,
}

impl Capability {
    fn applies(self, surface: Surface) -> bool {
        use Surface::*;
        match self {
            Self::Vision | Self::Tools | Self::StructuredOutput => {
                matches!(surface, Chat | Responses | Messages)
            }
            Self::Streaming => surface != Embeddings,
            Self::Stateful | Self::HostedTools => surface == Responses,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Embedding {
    dimensions: u32,
    metric: Metric,
    space_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Metric {
    Cosine,
    DotProduct,
    Euclidean,
}

type Capabilities = BTreeMap<Surface, BTreeMap<Capability, bool>>;

impl RouteConfig {
    pub(super) fn validate_properties(
        &self,
        surfaces: &[Surface],
        max_body_bytes: usize,
        location: &str,
    ) -> Result<(), String> {
        if self
            .region
            .iter()
            .chain(&self.service_tier)
            .any(|s| !valid_name(s))
        {
            return Err(format!(
                "{location}.region and service_tier require valid identifiers"
            ));
        }
        if let Some(embedding) = &self.embedding
            && (!surfaces.contains(&Surface::Embeddings)
                || embedding.dimensions == 0
                || !valid_name(&embedding.space_id))
        {
            return Err(format!(
                "{location}.embedding requires embeddings, positive dimensions and an exact space_id"
            ));
        }
        if (self.max_images.is_some() || !self.image_sizes.is_empty())
            && !surfaces.contains(&Surface::Images)
            || self.max_images.is_some_and(|n| !(1..=1000).contains(&n))
            || self.image_sizes.iter().any(|s| !valid_name(s))
        {
            return Err(format!(
                "{location} requires images, max_images from 1 to 1000 and exact image_sizes"
            ));
        }
        if let Some(bytes) = self.max_audio_bytes
            && (!surfaces.contains(&Surface::Transcriptions)
                || !(1..=max_body_bytes).contains(&bytes))
        {
            return Err(format!(
                "{location}.max_audio_bytes requires transcriptions and must fit the body limit"
            ));
        }
        Ok(())
    }

    pub(super) fn effective_capabilities(
        &self,
        surfaces: &[Surface],
        managed: bool,
        location: &str,
    ) -> Result<Capabilities, String> {
        use Capability::*;
        let mut caps = self.capabilities.clone();
        if caps
            .iter()
            .any(|(s, c)| !surfaces.contains(s) || c.keys().any(|k| !k.applies(*s)))
        {
            return Err(format!(
                "{location}.capabilities must match an enabled API and applicable capability"
            ));
        }
        for &surface in surfaces {
            let entries = caps.entry(surface).or_default();
            if surface == Surface::Images || (surface == Surface::Chat && managed) {
                if entries.insert(Streaming, false) == Some(true) {
                    return Err(format!(
                        "{location}.capabilities cannot enable streaming on this surface"
                    ));
                }
                if surface == Surface::Chat {
                    if entries.insert(Tools, false) == Some(true) {
                        return Err(format!(
                            "{location}.capabilities cannot enable tools on managed chat"
                        ));
                    }
                    entries.entry(StructuredOutput).or_insert(true);
                }
            }
        }
        Ok(caps)
    }
}

impl Route {
    pub fn mode(&self, surface: Surface) -> &'static str {
        if surface == Surface::Chat && self.managed.is_some() {
            "managed"
        } else {
            "raw"
        }
    }

    pub fn capability_row(&self, surface: Surface) -> Value {
        use Capability::*;
        let c = &self.capabilities[&surface];
        json!({
            "vision":c.get(&Vision),
            "tools":c.get(&Tools),
            "streaming":c.get(&Streaming),
            "structured_output":c.get(&StructuredOutput),
            "stateful":c.get(&Stateful),
            "hosted_tools":c.get(&HostedTools)
        })
    }

    pub fn validate_responses(&self, bytes: &[u8]) -> Result<(), &'static str> {
        let c = &self.capabilities[&Surface::Responses];
        let stateless = c.get(&Capability::Stateful) == Some(&false);
        let no_hosted = c.get(&Capability::HostedTools) == Some(&false);
        if !stateless && !no_hosted {
            return Ok(());
        }
        #[derive(Deserialize)]
        struct Parameters<'a> {
            #[serde(borrow)]
            previous_response_id: Option<&'a serde_json::value::RawValue>,
            #[serde(borrow)]
            conversation: Option<&'a serde_json::value::RawValue>,
            store: Option<bool>,
            #[serde(borrow)]
            tools: Option<&'a serde_json::value::RawValue>,
        }
        #[derive(Deserialize)]
        struct Tool {
            r#type: String,
        }
        let params = serde_json::from_slice::<Parameters<'_>>(bytes)
            .map_err(|_| "Invalid Responses parameters.")?;
        if stateless
            && (params.previous_response_id.is_some()
                || params.conversation.is_some()
                || params.store == Some(true))
        {
            return Err("This route accepts stateless Responses requests only.");
        }
        if no_hosted && let Some(raw) = params.tools {
            let tools = serde_json::from_str::<Vec<Tool>>(raw.get())
                .map_err(|_| "Expected a list of typed Responses tools.")?;
            if tools
                .iter()
                .any(|t| !matches!(t.r#type.as_str(), "function" | "custom"))
            {
                return Err("This route accepts caller-executed tools only.");
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Contract {
    routes: Vec<String>,
    surface: Surface,
    mode: Option<String>,
    #[serde(default)]
    requires: Vec<Capability>,
}

impl Contract {
    pub(super) fn validate(
        &self,
        routes: &BTreeMap<String, Route>,
        index: usize,
    ) -> Result<(), String> {
        if self.routes.is_empty() {
            return Err(format!("contract[{index}].routes cannot be empty"));
        }
        for (i, name) in self.routes.iter().enumerate() {
            let field = format!("contract[{index}].routes[{}]", i + 1);
            let route = routes
                .get(name)
                .ok_or_else(|| format!("{field} is absent or disabled"))?;
            if !route.surfaces.contains(&self.surface) {
                return Err(format!("{field} lacks the required API surface"));
            }
            if self
                .mode
                .as_deref()
                .is_some_and(|m| m != route.mode(self.surface))
            {
                return Err(format!("{field} does not match the required API mode"));
            }
            if self
                .requires
                .iter()
                .any(|k| route.capabilities[&self.surface].get(k) != Some(&true))
            {
                return Err(format!("{field} lacks an explicitly required capability"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn provider_profiles_preserve_each_raw_surface_and_managed_dialect() {
        use Surface::*;
        use UpstreamKind::*;
        for (kind, managed, expected) in [
            (
                Openai,
                Some(ManagedDialect::Openai),
                [true, true, true, true, true, false],
            ),
            (
                OpenaiCompatible,
                None,
                [true, true, true, true, true, false],
            ),
            (
                Ollama,
                Some(ManagedDialect::Ollama),
                [true, true, true, true, false, false],
            ),
            (
                Anthropic,
                Some(ManagedDialect::Anthropic),
                [false, false, false, false, false, true],
            ),
        ] {
            let profile = ProviderProfile::for_kind(kind, None, true, "test").unwrap();
            assert_eq!(profile.managed, managed);
            let surfaces = [
                Chat,
                Responses,
                Embeddings,
                Transcriptions,
                Images,
                Messages,
            ];
            assert_eq!(surfaces.map(|s| profile.raw.contains(&s)), expected);
        }
        let base = ProviderProfile::for_kind(Openai, None, true, "test").unwrap();
        let chat_only = ProviderProfile {
            raw: &[Chat],
            ..base
        };
        assert_eq!(chat_only.managed.unwrap().upstream_surface(), Chat);
        assert_eq!(
            chat_only.modes,
            [StructuredMode::Native, StructuredMode::Prompt]
        );
    }
}

use serde_json::{Value, json};

pub(super) fn strict(schema: &Value) -> Option<Value> {
    if schema["type"] != "object" {
        return None;
    }
    let mut rewritten = schema.clone();
    rewrite(&mut rewritten, 1)?;
    Some(rewritten)
}

fn rewrite(schema: &mut Value, depth: usize) -> Option<()> {
    if depth > 10 {
        return None;
    }
    let fields = schema.as_object_mut()?;
    let types = fields.get("type")?;
    let valid_type = |kind: &Value| {
        matches!(
            kind.as_str(),
            Some("object" | "array" | "string" | "number" | "integer" | "boolean" | "null")
        )
    };
    if !valid_type(types)
        && !types.as_array().is_some_and(|types| {
            types.len() == 2
                && types.iter().all(valid_type)
                && types.iter().any(|kind| kind == "null")
        })
    {
        return None;
    }

    let object = has_type(types, "object");
    let array = has_type(types, "array");
    let number = has_type(types, "number") || has_type(types, "integer");
    let string = has_type(types, "string");
    // Leave every other keyword to prompt mode. A caller that forbids retries
    // could not step down when the provider refuses it.
    if fields.iter().any(|(key, value)| match key.as_str() {
        "type" | "enum" | "const" | "title" | "description" => false,
        "properties" | "additionalProperties" | "required" => !object,
        "items" | "minItems" | "maxItems" => !array,
        "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" | "multipleOf" => !number,
        "format" => {
            !string
                || !matches!(
                    value.as_str(),
                    Some(
                        "date-time"
                            | "time"
                            | "date"
                            | "duration"
                            | "email"
                            | "hostname"
                            | "ipv4"
                            | "ipv6"
                            | "uuid"
                    )
                )
        }
        _ => true,
    }) {
        return None;
    }

    if object {
        if fields.get("additionalProperties") != Some(&Value::Bool(false)) {
            return None;
        }
        let required = fields.remove("required");
        let required = required.as_ref().and_then(Value::as_array);
        let properties = fields.get_mut("properties")?.as_object_mut()?;
        if required.is_some_and(|names| {
            names.iter().any(|name| {
                !name
                    .as_str()
                    .is_some_and(|name| properties.contains_key(name))
            })
        }) {
            return None;
        }
        for (name, child) in properties.iter_mut() {
            let nullable = allows_null(child);
            rewrite(child, depth + 1)?;
            if !required.is_some_and(|names| names.iter().any(|item| item == name.as_str()))
                && !nullable
            {
                *child = json!({"anyOf":[child.take(), {"type":"null"}]});
            }
        }
        let names = json!(properties.keys().collect::<Vec<_>>());
        fields.insert("required".into(), names);
    }
    if array {
        rewrite(fields.get_mut("items")?, depth + 1)?;
    }
    Some(())
}

fn has_type(types: &Value, name: &str) -> bool {
    types == name
        || types
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item == name))
}

fn allows_null(schema: &Value) -> bool {
    has_type(&schema["type"], "null")
        && schema.get("const").is_none_or(Value::is_null)
        && schema["enum"]
            .as_array()
            .is_none_or(|items| items.iter().any(Value::is_null))
}

pub(super) fn restore_optional(schema: &Value, instance: &mut Value) {
    if let (Some(properties), Some(values)) =
        (schema["properties"].as_object(), instance.as_object_mut())
    {
        let required = schema["required"].as_array();
        values.retain(|name, value| {
            let Some(child) = properties.get(name) else {
                return true;
            };
            if value.is_null()
                && !required.is_some_and(|names| names.iter().any(|item| item == name.as_str()))
                && !allows_null(child)
            {
                return false;
            }
            restore_optional(child, value);
            true
        });
    } else if let (Some(items), Some(values)) = (schema.get("items"), instance.as_array_mut()) {
        for value in values {
            restore_optional(items, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_stay_native_only_on_the_type_they_apply_to() {
        let kept = |child: Value| {
            let schema = json!({"type":"object","additionalProperties":false,
                "required":["value"],"properties":{"value":child}});
            let rewritten = strict(&schema);
            assert!(rewritten.as_ref().is_none_or(|r| *r == schema));
            rewritten.is_some()
        };
        let limits = |kind: &str, key: &str, value: Value| {
            let mut child = json!({"type":[kind, "null"],(key):value});
            if kind == "array" {
                child["items"] = json!({"type":"string"});
            }
            kept(child)
        };
        const KINDS: [&str; 5] = ["integer", "number", "array", "string", "boolean"];
        for (key, value, allowed) in [
            ("minimum", json!(1), &KINDS[..2]),
            ("maximum", json!(1), &KINDS[..2]),
            ("exclusiveMinimum", json!(1), &KINDS[..2]),
            ("exclusiveMaximum", json!(1), &KINDS[..2]),
            ("multipleOf", json!(5), &KINDS[..2]),
            ("minItems", json!(1), &KINDS[2..3]),
            ("maxItems", json!(1), &KINDS[2..3]),
            ("format", json!("date-time"), &KINDS[3..4]),
            ("format", json!("uri"), &[]),
            ("pattern", json!("^a"), &[]),
            ("minLength", json!(1), &[]),
            ("uniqueItems", json!(true), &[]),
        ] {
            for kind in KINDS {
                let expected = allowed.contains(&kind);
                assert_eq!(limits(kind, key, value.clone()), expected, "{key} {kind}");
            }
        }
    }

    #[test]
    fn nested_optional_fields_survive_generated_roundtrips() {
        for n in 0..500 {
            let name = format!("optional_{n}");
            let required = if n % 2 == 0 {
                json!(["present"])
            } else {
                json!(["present", "explicit"])
            };
            let child = json!({"type":"object","additionalProperties":false,
                "properties":{
                    (name.clone()):{"type":"integer","enum":[n,n+1]},
                    "explicit":{"type":["string","null"]},
                    "present":{"type":"boolean"}
                },"required":required});
            let original = json!({"type":"object","additionalProperties":false,
                "properties":{"list":{"type":"array","items":child}}});
            let opt = if n % 3 == 0 { json!(n) } else { Value::Null };
            let explicit = if n % 5 == 1 {
                json!("value")
            } else {
                Value::Null
            };
            let mut answer =
                json!({"list":[{"present":true,"explicit":explicit,(name.clone()):opt}]});
            let rewritten = strict(&original).expect("supported subset");
            assert!(
                jsonschema::options()
                    .offline()
                    .build(&rewritten)
                    .unwrap()
                    .is_valid(&answer)
            );
            restore_optional(&original, &mut answer);
            assert!(
                jsonschema::options()
                    .offline()
                    .build(&original)
                    .unwrap()
                    .is_valid(&answer)
            );
            let row = &answer["list"][0];
            assert_eq!(row.get("explicit"), Some(&explicit));
            assert_eq!(row.get(&name), (!opt.is_null()).then_some(&opt));
        }
        assert!(
            strict(&json!({"type":"object","properties":{},"additionalProperties":true})).is_none()
        );
    }
}

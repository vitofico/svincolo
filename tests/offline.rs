use serde_json::Value;
use std::{
    fs,
    io::Write,
    net::TcpListener,
    process::{Command, Stdio},
};

const BASE: &str = r#"
version=1
[server]
listen="127.0.0.1:0"
local_only=true

[[upstream]]
name="lab"
kind="openai_compatible"
base_url="http://127.0.0.1:1/v1"
managed_profile="prompt"

[[route]]
name="low"
upstream="lab"
locality="local"
surfaces={chat="managed",embeddings="raw"}
capabilities={chat={vision=true}}
embedding={dimensions=384,metric="cosine",space_id="index-v1"}
validation_retries=1

[[route]]
name="hidden"
upstream="lab"
locality="local"
surfaces={chat="raw"}
discover=false

[[caller]]
name="reader"
key_file="caller.key"
"#;

fn run(config: &str, args: &[&str], input: &str, exit: i32) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("router.toml");
    fs::write(&path, config).unwrap();
    fs::write(dir.path().join("caller.key"), "synthetic-token").unwrap();
    fs::write(dir.path().join("other.key"), "second-synthetic-token").unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_svincolo"))
        .args(args)
        .arg("--config")
        .arg(path)
        .arg("--json")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    for data in [&output.stdout, &output.stderr] {
        let contents = String::from_utf8_lossy(data);
        assert!(!contents.contains("private-example") && !contents.contains("synthetic-token"));
    }
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn check_never_binds_and_validates_grants_and_tier_contracts() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = BASE.replace("127.0.0.1:0", &occupied.local_addr().unwrap().to_string());
    let check = |s: &str, exit| run(s, &["check"], "", exit);
    let valid = check(&base, 0);
    assert_eq!(valid["config_sha256"].as_str().unwrap().len(), 64);
    assert!(
        valid["warnings"][0]
            .as_str()
            .unwrap()
            .contains("omits routes")
    );
    for routes in ["[]", "['*','low']", "['missing']"] {
        assert_eq!(check(&format!("{base}routes={routes}"), 78)["ok"], false);
    }
    for routes in ["['*']", "['low']"] {
        assert_eq!(
            check(&format!("{base}routes={routes}"), 0)["warnings"]
                .as_array()
                .unwrap()
                .len(),
            0
        );
    }
    for bad in [
        "surface_grants={low=['responses']}",
        "surface_grants={low=[]}",
        "routes=['hidden']\nsurface_grants={low=['chat']}",
        "invalid_field='private-example'",
    ] {
        assert_eq!(check(&format!("{base}{bad}"), 78)["ok"], false);
    }
    let tier = base.split("[[route]]").nth(1).unwrap();
    let middle = tier.replace("name=\"low\"", "name=\"middle\"");
    let high = tier.replace("name=\"low\"", "name=\"high\"");
    let contract = format!(
        "{base}[[route]]{middle}[[route]]{high}[[contract]]\nroutes=['low','middle','high']\nsurface='chat'\nmode='managed'\nrequires=['vision','structured_output']"
    );
    check(&contract, 0);
    for text in [
        contract.replace("surface='chat'", "surface='images'"),
        contract.replace("mode='managed'", "mode='raw'"),
        contract.replace("'vision'", "'tools'"),
    ] {
        check(&text, 78);
    }
}

#[test]
fn matrix_distinguishes_visibility_permission_and_locality() {
    let config = format!(
        r#"{BASE}routes=["low","hidden","remote"]
surface_grants={{low=["chat"]}}
[[caller]]
name="search"
key_file="other.key"
routes=["low"]
surface_grants={{low=["embeddings"]}}
[[upstream]]
name="hosted"
kind="openai_compatible"
base_url="https://example.invalid/v1"
[[route]]
name="remote"
upstream="hosted"
locality="cloud"
surfaces={{chat="raw"}}
"#
    );
    let matrix = run(&config, &["matrix"], "", 0);
    let rows = matrix["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    for row in rows {
        let reader = row["caller"] == "reader";
        let allowed = if row["route"] == "low" {
            reader == (row["api"] == "chat")
        } else {
            reader
        };
        assert_eq!(row["permitted"], allowed);
        assert_eq!(row["callable"], allowed && row["route"] != "remote");
        assert_eq!(row["visible"], allowed && row["route"] == "low");
    }
}

#[test]
fn planning_uses_live_preparation_without_echoing_content() {
    let input = r#"{"model":"low","messages":[{"role":"user","content":"private-example"}],"response_format":{"type":"json_schema","json_schema":{"schema":{"type":"object","properties":{},"additionalProperties":false}}},"max_tokens":40}"#;
    let cmd = &["plan", "--caller", "reader"];
    let result = run(BASE, cmd, input, 0);
    assert_eq!(result["api"], "chat");
    assert_eq!(result["token_field"], "max_tokens");
    assert_eq!(result["max_tokens"], 40);
    assert_eq!(result["modes"][0], "prompt");
    assert_eq!(result["max_attempts"], 2);
    let openai = BASE
        .replace("openai_compatible", "openai")
        .replace("managed_profile=\"prompt\"", "auth=\"none\"");
    let native = run(&openai, cmd, input, 0);
    assert_eq!(native["modes"][0], "native");
    assert_eq!(native["max_attempts"], 3);
    let unsupported = input.replace(
        "additionalProperties\":false",
        "additionalProperties\":true",
    );
    for (modes, expected) in [
        ("['native']", serde_json::json!(["native"])),
        ("['prompt']", serde_json::json!(["prompt"])),
        (
            "['native','prompt']",
            serde_json::json!(["native", "prompt"]),
        ),
        ("['prompt','native']", serde_json::json!(["prompt"])),
    ] {
        let config = openai.replace("validation_retries=1", &format!("structured_modes={modes}"));
        assert_eq!(run(&config, cmd, input, 0)["modes"], expected);
        if modes == "['native']" {
            assert_eq!(run(&config, cmd, &unsupported, 65)["ok"], false);
        } else {
            assert_eq!(
                run(&config, cmd, &unsupported, 0)["modes"],
                serde_json::json!(["prompt"])
            );
        }
    }
    let no_retry = run(
        &openai,
        &["plan", "--caller", "reader", "--no-retry"],
        input,
        0,
    );
    assert_eq!(no_retry["max_attempts"], 1);
    let invalid = input.replace("\"object\"", "\"private-example\"");
    assert_eq!(run(BASE, cmd, &invalid, 65)["ok"], false);
    assert_eq!(run(BASE, &["plan"], input, 65)["ok"], false);
    let no_access = format!("{BASE}routes=['hidden']");
    assert_eq!(run(&no_access, cmd, input, 65)["ok"], false);
}

#[test]
fn cross_field_warnings_and_mode_ordering() {
    let config = BASE
        .replace(
            "[server]",
            "[server]\nmax_body_bytes=4096\nmax_buffered_bytes=4096",
        )
        .replace("name=\"lab\"", "name=\"lab\"\nqueue_limit=1\nmax_wait_ms=0");
    let output = run(&config, &["check"], "", 0);
    let warnings = output["warnings"].as_array().unwrap();
    for issue in ["max_wait_ms", "queue byte budget", "managed work"] {
        assert!(warnings.iter().any(|w| w.as_str().unwrap().contains(issue)));
    }
    let reversed = BASE
        .replace("openai_compatible", "openai")
        .replace("managed_profile=\"prompt\"", "auth=\"none\"")
        .replace(
            "validation_retries=1",
            "structured_modes=['prompt','native']",
        );
    let output = run(&reversed, &["check"], "", 0);
    assert!(
        output["warnings"][0]
            .as_str()
            .unwrap()
            .contains("unreachable")
    );
}

#[test]
fn every_command_names_the_second_provider_of_a_fallback() {
    let config = BASE.replace("[server]", "[server]\nchat_fallbacks={low=\"reserve\"}")
        + r#"routes=["*"]
[[upstream]]
name="backup"
kind="openai_compatible"
base_url="http://127.0.0.1:2/v1"
managed_profile="prompt"
[[route]]
name="reserve"
upstream="backup"
upstream_model="pinned-model"
locality="local"
surfaces={chat="managed"}
"#;
    let expected =
        serde_json::json!({"route":"reserve","provider":"backup","upstream_model":"pinned-model"});
    let check = run(&config, &["check"], "", 0);
    assert_eq!(check["chat_fallbacks"]["low"], expected);
    let warning = |output: &Value| {
        let warnings = output["warnings"].to_string();
        warnings.contains("SVINCOLO_DATABASE_URL")
    };
    assert!(warning(&check));
    let matrix = run(&config, &["matrix"], "", 0);
    for row in matrix["rows"].as_array().unwrap() {
        let shown = row["route"] == "low" && row["api"] == "chat";
        assert_eq!(row.get("fallback"), shown.then_some(&expected));
    }
    let input = r#"{"model":"low","messages":[{"role":"user","content":"hello"}]}"#;
    let plan = ["plan", "--caller", "reader"];
    assert_eq!(run(&config, &plan, input, 0)["fallback"], expected);
    let once = run(
        &config,
        &["plan", "--caller", "reader", "--no-retry"],
        input,
        0,
    );
    assert_eq!(once.get("fallback"), None);

    let text = |config: &str, command: &str| {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("router.toml"), config).unwrap();
        fs::write(dir.path().join("caller.key"), "synthetic-token").unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_svincolo"))
            .args([command, "--config"])
            .arg(dir.path().join("router.toml"))
            .output()
            .unwrap();
        String::from_utf8(output.stdout).unwrap()
    };
    let shown = "reserve (backup, pinned-model)";
    assert!(text(&config, "check").contains(&format!("chat fallback low -> {shown}\n")));
    assert!(text(&config, "matrix").contains(&format!("\t{shown}\n")));
    assert!(!warning(&run(BASE, &["check"], "", 0)));
    for command in ["check", "matrix"] {
        assert!(!text(BASE, command).contains("fallback"));
    }
}

use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use panetone::domain::{AdmissionStatus, AgentBinding, EffectId};
use panetone::wakterm::{EventRead, WaktermCli, WaktermCliError};
use tempfile::tempdir;
use uuid::Uuid;

fn fake_cli(script_body: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempdir().unwrap();
    let path = directory.path().join("wakterm-fake");
    fs::write(
        &path,
        format!("#!/bin/bash\nset -euo pipefail\n{script_body}\n"),
    )
    .unwrap();
    panetone::test_support::seal_executable(&path);
    (directory, path)
}

fn binding() -> AgentBinding {
    AgentBinding {
        agent_id: "agent-zola".into(),
        incarnation_id: "incarnation-zola-7".into(),
        harness: "codex".into(),
        pane_id: Some(9),
    }
}

#[tokio::test]
async fn capabilities_are_cached_across_cli_clones() {
    let directory = tempdir().unwrap();
    let log = directory.path().join("capabilities.log");
    let script = format!(
        r#"
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo call >> '{}'
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","agents":[]}}'
else
  exit 9
fi
"#,
        log.display()
    );
    let (_script_directory, binary) = fake_cli(&script);
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));

    cli.capabilities().await.unwrap();
    cli.clone().catalog().await.unwrap();
    cli.capabilities().await.unwrap();

    assert_eq!(fs::read_to_string(log).unwrap(), "call\n");
}

#[tokio::test]
async fn event_pages_reuse_one_follow_process() {
    let directory = tempdir().unwrap();
    let log = directory.path().join("events.log");
    let script = format!(
        r#"
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent events"*"--follow --wait-ms 1000"* ]]; then
  echo call >> '{}'
  printf '%s\n' '{{"schema":"wakterm.agent-events.v1","status":"ok","requested_after_sequence":5,"oldest_available_sequence":1,"latest_sequence":6,"next_after_sequence":6,"events":[{{"sequence":6,"event_id":"event-6","kind":"turn_started","agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","observed_at":"2026-08-24T00:00:00Z"}}]}}'
  printf '%s\n' '{{"schema":"wakterm.agent-events.v1","status":"ok","requested_after_sequence":6,"oldest_available_sequence":1,"latest_sequence":6,"next_after_sequence":6,"events":[]}}'
else
  exit 9
fi
"#,
        log.display()
    );
    let (_script_directory, binary) = fake_cli(&script);
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));

    assert!(matches!(
        cli.event_page(5, 100).await.unwrap(),
        EventRead::Events {
            next_after_sequence: 6,
            ..
        }
    ));
    assert!(matches!(
        cli.clone().event_page(6, 100).await.unwrap(),
        EventRead::Events {
            next_after_sequence: 6,
            ..
        }
    ));
    assert_eq!(fs::read_to_string(log).unwrap(), "call\n");
}

#[tokio::test]
async fn real_cli_boundary_negotiates_joins_admits_and_resumes_terminals() {
    let (_directory, binary) = fake_cli(
        r#"
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","approval_control.v1","codex_output_shadow.experimental.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","agents":[{"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","pane_id":9,"name":"renamed display","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[{"pane_id":9,"tab_id":4,"window_id":2,"tab_title":"","effective_title":"route title"}]'
elif [[ "$operation" == *"agent events"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-events.v1","status":"ok","requested_after_sequence":100,"oldest_available_sequence":90,"latest_sequence":101,"next_after_sequence":101,"events":[{"sequence":101,"event_id":"event-101","kind":"assistant_message","agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","turn_id":"turn-1","observed_at":"2026-08-17T00:00:00Z","text":"done"}]}'
elif [[ "$operation" == *"agent admit"* ]]; then
  prompt=$(cat)
  [[ "$operation" == *"agent-zola --exact-agent-id --incarnation incarnation-zola-7"* ]]
  [[ "$operation" == *"--return-final --final-timeout-ms 9000"* ]]
  [[ "$prompt" == "exact prompt bytes" ]]
  request_id=""
  while (($#)); do
    if [[ "$1" == "--request-id" ]]; then
      request_id=$2
      break
    fi
    shift
  done
  printf '{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","return_final":true,"request":null,"detail":null}\n' "$request_id"
elif [[ "$operation" == *"agent send agent-zola"* ]]; then
  [[ "$(cat)" == "steer this turn" ]]
  printf '%s\n' '{"agent_id":"agent-zola","agent_name":"renamed display","pane_id":9,"transport":"observed_pty","submitted":true,"acknowledgement":{"kind":"session_observer","acknowledged":true,"latency_ms":10,"session_path":"/tmp/session","detail":null}}'
elif [[ "$operation" == *"agent approval"* ]]; then
  [[ "$operation" == *"--request-id 0123456789abcdef01234567"* ]]
  [[ "$operation" == *"--agent-id agent-zola"* ]]
  [[ "$operation" == *"--incarnation incarnation-zola-7"* ]]
  [[ "$operation" == *"--choice allow_once"* ]]
  printf '%s\n' '{"schema":"wakterm.agent-approval.v1","request_id":"0123456789abcdef01234567","agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","choice_id":"allow_once","resolved":true}'
elif [[ "$operation" == *"agent request watch"* ]]; then
  [[ "$operation" == *"--after 40 --once"* ]]
  printf '%s\n' '{"request_id":"11111111-1111-4111-8111-111111111111","target_agent_id":"agent-zola","state":"completed","final_message":"done","detail":null,"terminal_event_sequence":41}'
else
  echo "unexpected fake invocation" >&2
  exit 9
fi
"#,
    );
    let socket = tempdir().unwrap().path().join("mux.sock");
    let cli = WaktermCli::new(&binary, &socket, Duration::from_secs(2));

    let capabilities = cli.capabilities().await.unwrap();
    assert!(capabilities.general_event_consumer_enabled());
    let route_observations = AtomicUsize::new(0);
    let resolved = cli
        .resolve_stable_binding(9, || {
            route_observations.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(route_observations.load(Ordering::SeqCst), 1);
    assert_eq!(resolved, binding());
    assert_eq!(
        cli.resolve_route_binding("ROUTE TITLE", None)
            .await
            .unwrap(),
        binding()
    );
    assert!(matches!(
        cli.event_page(100, 10).await.unwrap(),
        EventRead::Events {
            next_after_sequence: 101,
            ..
        }
    ));

    let request_id =
        EffectId::new(Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap());
    let receipt = cli
        .admit(request_id, &resolved, "exact prompt bytes", true, 9_000)
        .await
        .unwrap();
    assert_eq!(receipt.status, AdmissionStatus::Accepted);
    assert_eq!(receipt.request_id, request_id);
    assert_eq!(receipt.prompt_written, Some(true));

    let steering = cli
        .steer(&resolved, "steer this turn", false)
        .await
        .unwrap();
    assert!(steering.acknowledged());

    let approval = cli
        .resolve_approval(
            "0123456789abcdef01234567",
            "agent-zola",
            "incarnation-zola-7",
            "allow_once",
            None,
        )
        .await
        .unwrap();
    assert!(approval.resolved);

    let events = cli.terminal_events(40).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].terminal_event_sequence, 41);
    assert_eq!(events[0].final_message.as_deref(), Some("done"));
}

#[tokio::test]
async fn an_urgent_steer_is_read_at_once_where_wakterm_supports_it() {
    for (capability, now, passed) in [
        (r#","agent_send_now.v1""#, true, true),
        (r#","agent_send_now.v1""#, false, false),
        ("", true, false),
    ] {
        let (_directory, binary) = fake_cli(
            &r#"
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1"EXTRA]}'
elif [[ "$operation" == *"agent send agent-zola"* ]]; then
  cat >/dev/null
  send_now=null
  if [[ "$operation" == *"--now"* ]]; then send_now='{"pressed":true,"detail":null}'; fi
  printf '{"agent_id":"agent-zola","agent_name":"zola","pane_id":9,"transport":"ObservedPty","submitted":true,"acknowledgement":{"kind":"observer","acknowledged":true,"latency_ms":1,"session_path":null,"detail":null},"send_now":%s}\n' "$send_now"
else
  exit 92
fi
"#
            .replace("EXTRA", capability),
        );
        let socket = tempdir().unwrap().path().join("mux.sock");
        let cli = WaktermCli::new(&binary, &socket, Duration::from_secs(2));
        let receipt = cli.steer(&binding(), "under attack", now).await.unwrap();
        assert!(receipt.acknowledged());
        assert_eq!(
            receipt.send_now.is_some_and(|sent| sent.pressed),
            passed,
            "{capability:?} {now}"
        );
    }
}

#[tokio::test]
async fn effective_route_merges_agents_across_tabs_and_prefers_the_requested_one() {
    let (_directory, binary) = fake_cli(
        r#"
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":12,"agents":[{"agent_id":"agent-first","incarnation_id":"inc-first","pane_id":4,"name":"first","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"},{"agent_id":"agent-second","incarnation_id":"inc-second","pane_id":9,"name":"second","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}]}'
elif [[ "$operation" == *"agent list --format json"* ]]; then
  printf '%s\n' '[{"pane_id":9,"metadata":{"declared_cwd":"/code/panetone-second"}},{"pane_id":4,"metadata":{"declared_cwd":"/code/panetone-first"}}]'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[{"pane_id":9,"tab_id":8,"window_id":2,"effective_title":"PANETONE"},{"pane_id":4,"tab_id":3,"window_id":1,"effective_title":"panetone"}]'
else
  exit 9
fi
"#,
    );
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));
    let live = cli.live_routes().await.unwrap();
    assert_eq!(live.routes().len(), 1);
    let route = live.route("PANETONE").unwrap();
    assert_eq!(route.agents.len(), 2);
    assert_eq!(route.select(None).unwrap().pane_id, Some(4));

    let preferred = AgentBinding {
        agent_id: "agent-second".into(),
        incarnation_id: "older-incarnation".into(),
        harness: "claude".into(),
        pane_id: Some(9),
    };
    assert_eq!(
        route.select(Some(&preferred)).unwrap().agent_id,
        "agent-second"
    );
}

#[tokio::test]
async fn incomplete_agent_incarnation_does_not_block_other_live_routes() {
    let (_directory, binary) = fake_cli(
        r#"
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":12,"agents":[{"agent_id":"agent-starting","incarnation_id":null,"pane_id":4,"name":"starting","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"},{"agent_id":"agent-ready","incarnation_id":"inc-ready","pane_id":9,"name":"ready","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[{"pane_id":4,"tab_id":3,"window_id":1,"effective_title":"starting"},{"pane_id":9,"tab_id":4,"window_id":1,"effective_title":"ready"}]'
else
  exit 9
fi
"#,
    );
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));

    let live = cli.live_routes().await.unwrap();
    assert_eq!(live.routes().len(), 2);
    assert!(matches!(
        live.resolve("starting", None),
        Err(WaktermCliError::RouteUnavailable(_))
    ));
    assert_eq!(
        live.resolve("ready", None).unwrap().incarnation_id,
        "inc-ready"
    );
}

#[tokio::test]
async fn real_cli_boundary_preserves_structured_observer_failure() {
    let (_directory, binary) = fake_cli(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
  exit 0
fi
cat >/dev/null
request_id=""
while (($#)); do
  if [[ "$1" == "--request-id" ]]; then request_id=$2; break; fi
  shift
done
printf '{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"observer_failure","definitive":true,"prompt_written":false,"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","return_final":true,"request":null,"detail":"observer cursor is unavailable"}\n' "$request_id"
"#,
    );
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));
    let receipt = cli
        .admit(EffectId::random(), &binding(), "prompt", true, 0)
        .await
        .unwrap();
    assert_eq!(receipt.status, AdmissionStatus::ObserverFailure);
    assert!(receipt.definitive);
    assert_eq!(receipt.prompt_written, Some(false));
}

#[tokio::test]
async fn admission_may_outlast_the_operation_deadline_while_wakterm_confirms_the_turn() {
    let (_directory, binary) = fake_cli(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
  exit 0
fi
cat >/dev/null
request_id=""
while (($#)); do
  if [[ "$1" == "--request-id" ]]; then request_id=$2; break; fi
  shift
done
sleep 1
printf '{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","detail":null}\n' "$request_id"
"#,
    );
    // Wakterm answers only after the agent starts a turn, which can take
    // longer than an ordinary operation's deadline.
    let cli = WaktermCli::new(
        binary,
        "/tmp/non-production.sock",
        Duration::from_millis(500),
    );
    let receipt = cli
        .admit(EffectId::random(), &binding(), "prompt", false, 0)
        .await
        .unwrap();
    assert_eq!(receipt.status, AdmissionStatus::Accepted);
}

#[tokio::test]
async fn a_refusal_given_before_a_long_prompt_is_read_is_the_outcome() {
    // Wakterm answers busy and exits without reading the prompt, which is
    // longer than a pipe holds, so writing the rest of it fails.
    let (_fake, binary) = fake_cli(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
  exit 0
fi
request_id=""
for ((i = 1; i <= $#; i++)); do
  if [[ "${!i}" == "--request-id" ]]; then j=$((i + 1)); request_id=${!j}; fi
done
printf '{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"busy","definitive":true,"prompt_written":false,"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","detail":"the input box holds text the user is typing"}\n' "$request_id"
"#,
    );
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2))
        .with_admission_timing(panetone::wakterm::AdmissionTiming {
            confirmation: Duration::from_secs(1),
            retry_delays: Vec::new(),
            retry_budget: Duration::ZERO,
        });
    let prompt = "x".repeat(512 * 1024);
    let receipt = cli
        .admit(EffectId::random(), &binding(), &prompt, false, 0)
        .await
        .unwrap();
    assert_eq!(receipt.status, AdmissionStatus::Busy);
}

#[tokio::test]
async fn an_unsettled_admission_is_asked_again_with_the_same_request_id() {
    let directory = tempdir().unwrap();
    let calls = directory.path().join("calls.log");
    let (_fake, binary) = fake_cli(&format!(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
  exit 0
fi
prompt=$(cat)
request_id=""
for ((i = 1; i <= $#; i++)); do
  if [[ "${{!i}}" == "--request-id" ]]; then j=$((i + 1)); request_id=${{!j}}; fi
done
echo "$request_id $prompt" >> '{log}'
# The first call reaches a mux that is restarting, and the second finds the
# first attempt still running elsewhere, so neither can settle it; asked a
# third time, Wakterm reports how that attempt ended.
calls=$(wc -l < '{log}')
if [[ $calls -eq 1 ]]; then
  echo "failed to connect to the mux" >&2
  exit 1
elif [[ $calls -eq 2 ]]; then
  status=indeterminate definitive=false written=null
else
  status=accepted definitive=true written=true
fi
printf '{{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"%s","definitive":%s,"prompt_written":%s,"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","detail":null}}\n' "$request_id" "$status" "$definitive" "$written"
"#,
        log = calls.display()
    ));
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2))
        .with_admission_timing(panetone::wakterm::AdmissionTiming {
            confirmation: Duration::from_secs(1),
            retry_delays: vec![Duration::from_millis(10); 3],
            retry_budget: Duration::from_secs(10),
        });
    let request = EffectId::random();
    let receipt = cli
        .admit(request, &binding(), "prompt", false, 0)
        .await
        .unwrap();
    assert_eq!(receipt.status, AdmissionStatus::Accepted);
    let line = format!("{request} prompt");
    assert_eq!(
        fs::read_to_string(&calls).unwrap(),
        format!("{line}\n{line}\n{line}\n")
    );
}

#[tokio::test]
async fn real_cli_boundary_bounds_time_and_output() {
    let (_directory, sleeping) = fake_cli("while :; do :; done");
    let cli = WaktermCli::new(
        sleeping,
        "/tmp/non-production.sock",
        Duration::from_millis(50),
    );
    assert!(matches!(cli.catalog().await, Err(WaktermCliError::Timeout)));

    let (_directory, noisy) = fake_cli("yes x | head -c 1100000");
    let cli = WaktermCli::new(noisy, "/tmp/non-production.sock", Duration::from_secs(2));
    assert!(matches!(
        cli.catalog().await,
        Err(WaktermCliError::OutputTooLarge(1_048_576))
    ));
}

#[tokio::test]
async fn real_cli_boundary_rejects_incompatible_or_incomplete_capabilities() {
    let (_directory, binary) = fake_cli(
        r#"printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":2,"capabilities":[]}'"#,
    );
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));
    let result = cli.capabilities().await;
    assert!(
        matches!(
            result,
            Err(WaktermCliError::IncompatibleApi { major: 2, .. })
        ),
        "unexpected result: {result:?}"
    );

    let (_directory, binary) = fake_cli(
        r#"printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1"]}'"#,
    );
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));
    assert!(matches!(
        cli.capabilities().await,
        Err(WaktermCliError::MissingCapability("prompt_admission.v1"))
    ));
}

#[tokio::test]
async fn configured_development_mux_matches_the_current_contract() {
    let (Ok(binary), Ok(socket)) = (
        std::env::var("PANETONE_TEST_WAKTERM_BIN"),
        std::env::var("PANETONE_TEST_WAKTERM_SOCKET"),
    ) else {
        return;
    };
    assert!(
        socket.contains("panetone-wakterm-dev"),
        "the live adapter test refuses a production-looking mux socket"
    );
    let cli = WaktermCli::new(binary, socket, Duration::from_secs(5));
    assert!(cli.version().await.unwrap().starts_with("wakterm "));
    let capabilities = cli.capabilities().await.unwrap();
    assert!(capabilities.general_event_consumer_enabled());
    let catalog = cli.catalog().await.unwrap();
    assert_eq!(catalog.schema, "wakterm.agent-api.v1");
}

#[tokio::test]
async fn event_pages_accept_approval_requests() {
    // A live Wakterm approval_requested event, with its question text replaced.
    let event = fs::read_to_string("tests/fixtures/approval_requested_event.json").unwrap();
    let event: serde_json::Value = serde_json::from_str(&event).unwrap();
    let page = serde_json::json!({
        "schema": "wakterm.agent-events.v1",
        "status": "ok",
        "requested_after_sequence": 100,
        "oldest_available_sequence": 1,
        "latest_sequence": 101,
        "next_after_sequence": 101,
        "events": [event],
    });
    let directory = tempdir().unwrap();
    let page_file = directory.path().join("page.json");
    fs::write(&page_file, format!("{page}\n")).unwrap();
    let (_script_directory, binary) = fake_cli(&format!(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","approval_control.v1"]}}'
elif [[ "$*" == *"agent events"* ]]; then
  cat '{}'
else
  exit 9
fi
"#,
        page_file.display()
    ));
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));

    match cli.event_page(100, 100).await.unwrap() {
        EventRead::Events { events, .. } => {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kind, "approval_requested");
            assert!(events[0].approval().unwrap().is_some());
        }
        other => panic!("unexpected event read: {other:?}"),
    }
}

#[tokio::test]
async fn event_pages_accept_input_accepted_events() {
    // The shape Wakterm documents for input_accepted_events.v1.
    let page = serde_json::json!({
        "schema": "wakterm.agent-events.v1",
        "status": "ok",
        "requested_after_sequence": 100,
        "oldest_available_sequence": 1,
        "latest_sequence": 101,
        "next_after_sequence": 101,
        "events": [{
            "sequence": 101,
            "event_id": "input-101",
            "kind": "input_accepted",
            "agent_id": "agent-zola",
            "incarnation_id": "incarnation-zola-7",
            "observed_at": "2026-10-07T00:00:00Z",
            "turn_id": null,
            "lifecycle": null,
            "reason": "queued",
            "turn_state": null,
            "text": null,
            "outcome": null,
            "recoverable": null,
            "detail": null,
            "approval": null,
            "input_sha256": "0b5f6a1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f90"
        }],
    });
    let directory = tempdir().unwrap();
    let page_file = directory.path().join("page.json");
    fs::write(&page_file, format!("{page}\n")).unwrap();
    let (_script_directory, binary) = fake_cli(&format!(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","input_accepted_events.v1"]}}'
elif [[ "$*" == *"agent events"* ]]; then
  cat '{}'
else
  exit 9
fi
"#,
        page_file.display()
    ));
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));
    match cli.event_page(100, 100).await.unwrap() {
        EventRead::Events { events, .. } => {
            assert_eq!(events[0].kind, "input_accepted");
            assert_eq!(events[0].visible_output_body(), Ok(None));
            assert_eq!(events[0].approval(), Ok(None));
        }
        other => panic!("unexpected event read: {other:?}"),
    }
}

#[tokio::test]
async fn prompts_for_one_agent_are_written_one_at_a_time() {
    let directory = tempdir().unwrap();
    let log = directory.path().join("writes.log");
    let script = format!(
        r#"
if [[ "$*" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
  exit 0
fi
cat >/dev/null
request_id=""
while (($#)); do
  if [[ "$1" == "--request-id" ]]; then request_id=$2; break; fi
  shift
done
echo start >> '{log}'
sleep 0.3
echo end >> '{log}'
printf '{{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-zola","incarnation_id":"incarnation-zola-7","detail":null}}\n' "$request_id"
"#,
        log = log.display()
    );
    let (_script_directory, binary) = fake_cli(&script);
    let cli = WaktermCli::new(binary, "/tmp/non-production.sock", Duration::from_secs(2));
    let other = cli.clone();
    let target = binding();

    let (first, second) = tokio::join!(
        cli.admit(EffectId::random(), &target, "first", false, 0),
        other.admit(EffectId::random(), &target, "second", false, 0),
    );
    first.unwrap();
    second.unwrap();
    assert_eq!(fs::read_to_string(log).unwrap(), "start\nend\nstart\nend\n");
}

//! Indexes for lookups by a value inside a record, and the queries that must
//! match them word for word.
//!
//! The store runs on one thread, so a query that reads a whole table holds up
//! every message behind it. SQLite uses an index on an expression, or on some
//! of the rows, only when the query repeats that expression or condition.

/// Created at every start when missing, which needs no schema version: a
/// build that does not know an index still reads and maintains it.
pub(super) const INDEXES: &str = "
    CREATE INDEX IF NOT EXISTS agent_events_kind ON agent_events(agent_id, kind, sequence);
    CREATE INDEX IF NOT EXISTS agent_events_turn
        ON agent_events(agent_id, json_extract(record_json, '$.turn_id'), kind, sequence);
    CREATE INDEX IF NOT EXISTS agent_events_input_hash
        ON agent_events(agent_id, json_extract(record_json, '$.input_sha256'), sequence)
        WHERE kind IN ('input_accepted', 'turn_started');
    CREATE INDEX IF NOT EXISTS agent_events_input_request
        ON agent_events(agent_id, json_extract(record_json, '$.request_id'), sequence)
        WHERE kind IN ('input_accepted', 'turn_started');
    CREATE INDEX IF NOT EXISTS agent_events_approval
        ON agent_events(json_extract(record_json, '$.approval.request_id'), sequence)
        WHERE kind = 'approval_requested';
    CREATE INDEX IF NOT EXISTS agent_events_observer_failure
        ON agent_events(kind) WHERE kind = 'observer_failure';
    CREATE INDEX IF NOT EXISTS workflows_unreturned ON workflows(request_id)
        WHERE json_extract(record_json, '$.command.return_final') = 1
          AND COALESCE(json_extract(record_json, '$.response.delivery_state'), '') != 'steered'
          AND json_type(record_json, '$.workflow.submitted_target') = 'object';
    CREATE INDEX IF NOT EXISTS outbox_receipt
        ON outbox(channel, destination, json_extract(record_json, '$.external_receipt'), updated_at_ms)
        WHERE state = 'delivered';
    CREATE INDEX IF NOT EXISTS outbox_buttons ON outbox(channel, created_at_ms)
        WHERE state = 'delivered' AND json_array_length(record_json, '$.actions') > 0;
    CREATE INDEX IF NOT EXISTS inbox_state ON inbox(state, created_at_ms);
    CREATE INDEX IF NOT EXISTS inbox_sender
        ON inbox(channel, json_extract(record_json, '$.sender_id'), created_at_ms);
    CREATE INDEX IF NOT EXISTS inbox_proof
        ON inbox(json_extract(record_json, '$.proof.agent_id'),
                 json_extract(record_json, '$.proof.request_id'),
                 json_extract(record_json, '$.proof.input_sha256'),
                 json_extract(record_json, '$.proof.tab_expanded_sha256'),
                 created_at_ms);
    CREATE INDEX IF NOT EXISTS reply_messages_request
        ON reply_messages(json_extract(record_json, '$.request_id'));
    CREATE INDEX IF NOT EXISTS room_deliveries_agent ON room_deliveries(agent_id);
";

pub(super) const APPROVAL: &str = "
    SELECT route_id, record_json FROM agent_events
    WHERE kind = 'approval_requested'
      AND json_extract(record_json, '$.approval.request_id') = ?1
      AND route_id IS NOT NULL
    ORDER BY sequence DESC LIMIT 1";

pub(super) const APPROVAL_POSTS: &str = "
    SELECT record_json FROM outbox INDEXED BY outbox_buttons
    WHERE channel = 'telegram' AND state = 'delivered' AND created_at_ms >= ?1
      AND json_array_length(record_json, '$.actions') > 0
      AND EXISTS (
          SELECT 1 FROM json_each(record_json, '$.actions')
          WHERE json_extract(value, '$.id') LIKE 'wakap:%')";

pub(super) const FORM_POST: &str = "
    SELECT record_json FROM outbox INDEXED BY outbox_buttons
    WHERE channel = 'telegram' AND state = 'delivered'
      AND json_array_length(record_json, '$.actions') > 0
      AND EXISTS (
          SELECT 1 FROM json_each(record_json, '$.actions')
          WHERE json_extract(value, '$.id') LIKE 'wakf:' || ?1 || ':%')
    ORDER BY rowid DESC LIMIT 1";

/// Two lookups rather than one with OR, which SQLite does not split over the
/// two indexes.
pub(super) const INPUT_RECORDED: &str = "
    SELECT 1 FROM agent_events
    WHERE agent_id = ?1 AND sequence > ?2
      AND kind IN ('input_accepted', 'turn_started')
      AND json_extract(record_json, '$.request_id') = ?5
    UNION ALL
    SELECT 1 FROM agent_events
    WHERE agent_id = ?1 AND sequence > ?2
      AND kind IN ('input_accepted', 'turn_started')
      AND json_extract(record_json, '$.input_sha256') IN (?3, ?4)
    LIMIT 1";

pub(super) const TURN_END_AFTER: &str = "
    SELECT created_at_ms FROM agent_events
    WHERE agent_id = ?1 AND kind = 'turn_final' AND sequence > ?2
    ORDER BY sequence LIMIT 1";

pub(super) const IN_TURN: &str = "
    SELECT COALESCE((SELECT MAX(sequence) FROM agent_events
                     WHERE agent_id = ?1 AND kind = 'turn_started'), 0)
         > COALESCE((SELECT MAX(sequence) FROM agent_events
                     WHERE agent_id = ?1 AND kind = 'turn_final'), 0)";

pub(super) const TURN_ORIGIN: &str = "
    SELECT channel, json_extract(record_json, '$.destination') FROM inbox
    WHERE json_extract(record_json, '$.proof.agent_id') = ?1
      AND (json_extract(record_json, '$.proof.request_id') = ?3
           OR ?2 IN (
               json_extract(record_json, '$.proof.input_sha256'),
               json_extract(record_json, '$.proof.tab_expanded_sha256')
           ))
    ORDER BY created_at_ms DESC LIMIT 1";

/// A steered request is answered by message, not by a terminal.
pub(super) const UNRESOLVED_TERMINAL: &str = "
    SELECT EXISTS(
        SELECT 1 FROM workflows
        WHERE json_extract(record_json, '$.command.return_final') = 1
          AND COALESCE(json_extract(record_json, '$.response.delivery_state'), '') != 'steered'
          AND json_type(record_json, '$.workflow.submitted_target') = 'object'
          AND NOT EXISTS(
              SELECT 1 FROM return_deliveries AS returned
              WHERE returned.request_id = workflows.request_id))";

pub(super) const DELIVERED_OUTBOX: &str = "
    SELECT record_json FROM outbox
    WHERE channel = ?1 AND destination = ?2 AND state = 'delivered'
      AND json_extract(record_json, '$.external_receipt') = ?3
    ORDER BY updated_at_ms DESC LIMIT 1";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookups_by_a_recorded_value_use_their_index() {
        let mut connection = rusqlite::Connection::open_in_memory().unwrap();
        super::super::migrate_schema(&mut connection).unwrap();
        connection.execute_batch(INDEXES).unwrap();
        for (sql, indexes) in [
            (APPROVAL, vec!["agent_events_approval"]),
            (APPROVAL_POSTS, vec!["outbox_buttons"]),
            (FORM_POST, vec!["outbox_buttons"]),
            (
                INPUT_RECORDED,
                vec!["agent_events_input_request", "agent_events_input_hash"],
            ),
            (TURN_END_AFTER, vec!["agent_events_kind"]),
            (IN_TURN, vec!["agent_events_kind"]),
            (TURN_ORIGIN, vec!["inbox_proof"]),
            (UNRESOLVED_TERMINAL, vec!["workflows_unreturned"]),
            (DELIVERED_OUTBOX, vec!["outbox_receipt"]),
        ] {
            let mut statement = connection
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap();
            let values = vec!["x"; statement.parameter_count()];
            let plan = statement
                .query_map(rusqlite::params_from_iter(values), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .join("\n");
            for index in indexes {
                assert!(plan.contains(index), "{index} is unused:\n{plan}\n{sql}");
            }
        }
    }
}

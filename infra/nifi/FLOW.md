# NiFi flow for the ETL stage

Manual setup notes, not an importable template and not executed for this
repository (see `infra/README.md`). It reproduces what `02_stream_etl/etl.py`
does, processor by processor.

## 1. ConsumeKafkaRecord_2_6 (twice, or once per topic)

- Topic: `parking.gate_events` (first processor), `parking.sensor_events` (second)
- Group ID: `parking-etl`
- Record Reader: `JsonTreeReader`, schema inference off, schema written below
- Record Writer: `JsonRecordSetWriter`

## 2. ValidateRecord

- Schema: the same schema, with `event_id` and `event_type` required
- Validation strategy: "Allow extra fields", "Fail on invalid" off, and route
  invalid records to a `Quarantine` funnel
- This is where a record with `state` outside {occupied, free}, an unknown
  `space_id` or an unparseable `ts` leaves the main flow

## 3. UpdateRecord (the cleaning step)

- `/section` is replaced by the section from a `LookupRecord` against
  `data/reference/spaces.csv`, so a gate read with the wrong section is corrected
  instead of being dropped
- `/ts` is normalised to `yyyy-MM-dd'T'HH:mm:ss'Z'` with `toDate`

## 4. PublishKafkaRecord_2_6

- Topic: `parking.processed`
- Delivery guarantee: `wait for all replicas`
- Key: `space_id` when present, else `gate_id`, so one space stays on one partition

## Record schema

```json
{
  "type": "record",
  "name": "parking_event",
  "fields": [
    {"name": "event_id",   "type": "string"},
    {"name": "event_type", "type": {"type": "enum", "name": "kind",
       "symbols": ["space_transition", "gate_entry", "gate_exit"]}},
    {"name": "ts",         "type": "string"},
    {"name": "section",    "type": "string"},
    {"name": "space_id",   "type": ["null", "string"], "default": null},
    {"name": "state",      "type": ["null", "string"], "default": null},
    {"name": "gate_id",    "type": ["null", "string"], "default": null},
    {"name": "plate",      "type": ["null", "string"], "default": null},
    {"name": "source",     "type": "string"}
  ]
}
```

## Session building

NiFi has no native "pair an occupied event with the next free event per space".
Two options, both used in practice:

1. Leave session building to the Spark stage (the Spark job in `infra/spark/`
   does the windowed aggregation directly on events, so it does not need sessions).
2. Run `02_stream_etl/etl.py` after NiFi as a small Python consumer, which is what
   the Python pipeline does in one step.

The Python stage is the reference implementation either way: same rules, same
output columns.

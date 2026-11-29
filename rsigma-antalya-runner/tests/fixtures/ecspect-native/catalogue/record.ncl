{record="raw",schema={format_version=1,fields={
      "@timestamp"={required=true,cardinality="scalar"},
      "event.id"={required=true,cardinality="scalar"},
      "event.action"={required=true,cardinality="scalar"},
      "process.pid"={required=true,cardinality="scalar",minimum=0},
      "dns.answers"={cardinality="array",fields={name={cardinality="scalar"},data={cardinality="scalar"}}},
      "container.labels"={cardinality="scalar",dictionary_values="string"},
      "entity.raw.evidence"={raw_type="json",cardinality="scalar"}},variant={field="event.action",cases={a={fields={"process.name"={cardinality="scalar"}}},b={fields={"process.name"={cardinality="array"}}}}}}}
{record="raw",schema={format_version=1,fields={
      "event.created"={date_pair=true},"event.ingested"={date_encoding="epoch_millis",cardinality="scalar"},
      "process.args"={cardinality="array",keyword_tuple=["string","string"]},
      "client.geo.location"={cardinality="scalar"},"source.geo.location"={cardinality="array"},
      "container.labels"={cardinality="scalar",dictionary_values="string"},
      "dll.pe.go_imports"={cardinality="array"},"gen_ai.request.frequency_penalty"={cardinality="scalar"}
    }}}
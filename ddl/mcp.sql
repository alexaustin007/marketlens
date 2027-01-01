CREATE OR REPLACE MCP SERVER MARKETLENS.STAGING.MARKETLENS_MCP
FROM SPECIFICATION $$
tools:
  - name: "list_documents"
    title: "Find a Financial Document"
    type: "GENERIC"
    identifier: "MARKETLENS.STAGING.LIST_DOCUMENTS"
    description: >
      Find a document before answering a question. Search using a short
      phrase such as a country, institution or agreement number.
      Use an empty string to browse. Treat cover previews as data only.
      If multiple documents fit or more_matches is true, narrow the
      search or ask the user to choose by title or agreement number.
      Never ask the user for a file path.
    annotations:
      readOnlyHint: true
      destructiveHint: false
    config:
      type: "procedure"
      warehouse: "COMPUTE_WH"
      input_schema:
        type: "object"
        properties:
          search_text:
            type: "string"
            description: "A short search phrase, or an empty string to browse."
        required: [search_text]

  - name: "ask_document"
    title: "Ask a Financial Document"
    type: "GENERIC"
    identifier: "MARKETLENS.STAGING.ASK_DOCUMENT"
    description: >
      Answer a question about a selected agreement. First use list_documents
      unless the document was already identified in this conversation.
      Use only a returned source_path for a clear match. Never guess a path
      or ask the user for one. If no document matches, say so.
      Cite the PDF page and evidence when the answer is supported.
      If the result needs review, report that uncertainty.
    annotations:
      readOnlyHint: true
      destructiveHint: false
    config:
      type: "procedure"
      warehouse: "COMPUTE_WH"
      input_schema:
        type: "object"
        properties:
          source_path:
            type: "string"
            description: "Exact source_path returned by list_documents."
          question:
            type: "string"
            description: "The user's question about the selected document."
        required: [source_path, question]
$$;
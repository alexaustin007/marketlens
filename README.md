# MarketLens

MarketLens uses Snowflake to answer two kinds of financial questions. For a question like “What was JPM’s closing price on a trading day?”, it builds a table of daily prices. For a question like “How much credit does this agreement provide?”, it searches the PDF and returns an answer with a page number and a supporting quote.

[Prefect](prefect/prefect.yaml) coordinates two workflows. Both use the same worker and can run independently from the Prefect dashboard.

## 1. JPM daily prices

**Twelve Data → Snowflake → dbt → daily price table**

1. **Fetch the prices.** The [JPM Prefect flow](prefect/flows/jpm_daily_prices.py) calls `MARKETLENS_DEV.RAW.LOAD_JPM_PRICES()`. The procedure asks Twelve Data for five trading days of JPM prices. Snowflake saves the JSON response in an internal stage, a file storage area inside Snowflake.
2. **Check the load.** The procedure uses a fingerprint of the JSON to name the file. Identical responses get the same filename. Snowflake copies the full response into one row of [`RAW.HISTORICAL_PRICES`](ddl/marketlens.sql). Prefect checks that exactly one row exists for that filename before starting dbt.
3. **Split the response into days.** The [dbt staging view](dbt/models/staging/stg_twelvedata_daily_prices.sql) uses `FLATTEN` to turn the five prices inside that row into five rows. Each keeps its source filename and load time.
4. **Handle corrections.** The [intermediate view](dbt/models/intermediate/market/int_market_daily_prices.sql) groups records by stock symbol and trading date. If two loads cover the same day, `ROW_NUMBER()` keeps the most recently loaded record.
5. **Build the table.** dbt writes the opening, high, low and closing prices plus trading volume to `MARKETLENS_DEV.MARTS.FCT_MARKET_DAILY`, with one row per stock and trading date.

The [dbt tests](dbt/models/intermediate/market/int_market_daily_prices.yml) check for missing symbols, missing dates and duplicate symbol-date pairs. A unit test also gives the model two prices for the same day and checks that the newer one wins.

## 2. Document intelligence

**PDF → saved page text and embeddings → answer with a citation**

The [Snowflake procedures](snowflake/document_intelligence/process_documents.sql) separate preparing a PDF from asking questions about it.

### How embeddings work

An **embedding** is a list of numbers that represents the meaning of a piece of text. It helps Snowflake match a question like “How much credit did the lender agree to provide?” to a clause that uses different words, such as “a credit in an amount equivalent to.”

MarketLens uses the same Cortex `AI_EMBED` model twice, at different times.

| When | What Snowflake embeds | What happens to the result |
| --- | --- | --- |
| Preparing a PDF | The text of each page | Snowflake saves one embedding per page for reuse. |
| Asking a question | Only the question | Snowflake compares it with the saved page embeddings to find relevant passages. |

### Prepare the document in Prefect

1. `PROCESS_DOCUMENTS()` downloads a public World Bank financing agreement directly into the [internal stage](ddl/document_intelligence.sql) named `MARKETLENS.STAGING.DOCUMENT_STAGE`. By default, the flow skips the download and works with PDFs already in the stage.
2. Prefect refreshes the file listing and calls `BUILD_DOCUMENT_PAGES()`. For a new PDF, Cortex uses `AI_PARSE_DOCUMENT` to read the text on each page, then `AI_EMBED` to create the page embeddings.
3. Snowflake saves the page number, text and embedding together in `MARKETLENS.STAGING.DOCUMENT_PAGES`. Prefect checks that every page appears once and has both text and an embedding.

The six-page agreement produced six rows. On the second run, the file path, fingerprint, embedding model and parsing version all matched. The procedure reused all six rows without parsing or embedding the PDF again.

### Ask a question in Snowflake

`MARKETLENS.STAGING.ASK_DOCUMENT` takes a document path and a question. It embeds the question and uses **cosine similarity** to rank the pages by how closely their meaning matches the question. Cortex then reads the text of the three highest-ranked pages and uses `AI_COMPLETE` to return an answer, a PDF page number and a supporting quote.

Two questions about the same agreement illustrate why the wording matters.

| Question | Answer | PDF page |
| --- | --- | --- |
| What is the original credit amount? | 107,000,000 SDR (Special Drawing Rights) | 2 |
| What is the payment currency? | Dollars | 3 |

In the credit amount test, page 3 ranked first by similarity. Reading the top three pages let Cortex find the amount on page 2. The procedure checks that the cited page was retrieved and that the quote appears on it. A failed check returns `NEEDS_REVIEW`. If the retrieved pages do not support an answer, the model can return `NOT_FOUND`.

The [evaluation example](evals/datasets/world_bank_4683_ta.json) records the verified amount, unit, page and source clause for comparison with later answers.

### Ask a question in Claude

In this example, a user asks how much credit the World Bank provided under the Tanzania financing agreement. Claude returns **107 million Special Drawing Rights (SDR)**, quotes the agreement and cites **PDF page 2**.

![Claude shows the Tanzania question, both Snowflake tool calls, the credit amount and the page 2 citation](docs/screenshots/claude-tanzania-answer.jpg)

The Snowflake connector gives Claude access to two tools through the Model Context Protocol (MCP). First, `list_documents` searches for “Tanzania” and returns the matching agreement’s path. Claude passes that path and the question to `ask_document`, which searches the saved pages. The user only needs to know the agreement’s name.

![Snowflake enabled in the Connectors menu of a Claude chat](docs/screenshots/claude-snowflake-connector.jpg)

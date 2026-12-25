# Data engineering projects

![tests](https://github.com/prashanthkunduru6/data-engineering-projects/actions/workflows/tests.yml/badge.svg)

Five personal projects by Prashanth Reddy Kunduru, Senior Data Engineer. Each takes on a problem from real data platforms. They use made-up data and contain no employer code.

| Project | The problem | Built with |
|---|---|---|
| [**self-healing-lakehouse**](self-healing-lakehouse) | Find the one bad batch among many, take it out, rebuild only what it touched, and publish in one step while new data keeps arriving | Python, DuckDB, Parquet, sqlglot |
| [streaming-lakehouse](streaming-lakehouse) | Store each event exactly once when the source sends repeats, late events and broken rows | PySpark, Structured Streaming |
| [warehouse-mcp-server](warehouse-mcp-server) | Let an AI agent query a warehouse without changing data or seeing personal details | Python, MCP, DuckDB |
| [spark-skew-lab](spark-skew-lab) | Fix a Spark join where one customer owns 60% of the rows | PySpark |
| [data-contracts](data-contracts) | Stop a release when a file breaks its owner's rules | Python, DuckDB, YAML |

Every project has a README with how to run it, what it shows and its limits. All 55 tests run on each push.

[Portfolio](https://prashanthkunduru6.github.io) · [LinkedIn](https://www.linkedin.com/in/prashanth-k-646k65)

# AI Assistance and Project Development Prompt Log

## INTERNET NERVE --- Network Performance Monitoring and Analytics Platform

**Purpose:** This document records representative prompts and technical
questions that may be used to describe the AI-assisted development
process for the INTERNET NERVE project.

**Note on accuracy:** The prompts below are reconstructed examples based
on the project's development activities. They are not presented as an
exact transcript or a complete record of every interaction. They
illustrate areas where an AI assistant can support technical learning,
troubleshooting, implementation planning, and documentation. Project
decisions, execution, testing, and verification should be described
according to the work actually performed.

------------------------------------------------------------------------

## 1. Project Planning and Requirements

1.  Help me define the scope of a network performance monitoring
    platform using RIPE Atlas measurement data.
2.  What measurable business objectives can be derived from packet-loss
    and network-latency measurements?
3.  Explain how to structure a data engineering project using a Bronze,
    Silver, and Gold architecture.
4.  Suggest a suitable architecture using PostgreSQL, object storage,
    Apache Spark, Parquet, and a dashboard.
5.  Explain the role of each component in the proposed architecture and
    identify the dependencies between them.

## 2. RIPE Atlas Data and PostgreSQL

6.  Explain how RIPE Atlas measurement results can be collected and
    stored for later analysis.
7.  Help me inspect a PostgreSQL table containing RIPE Atlas ping
    measurement results.
8.  Which fields are useful for calculating packet loss and network
    latency?
9.  Write SQL queries to count packets sent, received, and lost.
10. How should unavailable or invalid RTT values be handled when
    calculating average latency?
11. Help me validate the number of records and the date range in the
    measurement dataset.

## 3. Object Storage and Parquet

12. Explain how to configure Silo Object Storage for a data engineering
    project.
13. How can a Python application connect to an S3-compatible
    object-storage endpoint?
14. Help me organise raw, bronze, silver, and gold data into separate
    storage buckets or prefixes.
15. Explain why Parquet is suitable for analytical datasets.
16. How can I verify that Parquet objects have been uploaded and can be
    read from object storage?

## 4. Apache Spark and Data Processing

17. Help me configure PySpark on Windows with Java 17.
18. How can Spark read PostgreSQL data using the PostgreSQL JDBC driver?
19. Help me design a Bronze ingestion step that transfers measurement
    data into object storage.
20. How should the Silver processing step clean and standardise the
    Bronze data?
21. How can the Gold processing step create analytical datasets for the
    dashboard?
22. Help me troubleshoot Spark, Hadoop, Java, and Windows environment
    configuration errors.
23. How can I identify the latest available Silver or Gold Parquet
    processing run?

## 5. Dashboard and Analytics

24. Help me design a Streamlit dashboard for packet-loss analysis and
    network-latency analysis.
25. Which KPIs should be displayed for packet-loss monitoring?
26. How can I calculate packet-loss percentage from packets sent and
    received?
27. How can I calculate average and maximum latency by destination?
28. Help me create interactive destination filters and charts using
    Pandas and Plotly.
29. How can the Streamlit dashboard load the latest Gold Parquet data
    from Silo?
30. How can I display the latest processing run, record count, and
    data-loading timestamp?
31. Help me troubleshoot errors when starting the dashboard with
    Streamlit.

## 6. Testing and Validation

32. Suggest checks to confirm that PostgreSQL is reachable and contains
    measurement records.
33. How can I verify that the object-storage service and required
    buckets are available?
34. What checks can confirm that the dashboard is reading Gold-layer
    data rather than raw database data?
35. Help me validate packet-loss and latency calculations against SQL
    query results.
36. What limitations should be documented when interpreting high latency
    or packet-loss measurements?

## 7. Git, GitHub, and Documentation

37. Help me prepare a safe `.gitignore` file for a Python project
    containing virtual environments, local databases, and credentials.
38. Explain how to initialise Git and commit the project files from
    Windows PowerShell.
39. How can I connect a local project to a new GitHub repository and
    push the main branch?
40. How can I verify that the committed files match the GitHub remote
    branch?
41. Help me structure a README with the project overview, architecture,
    setup instructions, and execution steps.
42. Help me prepare a concise technical explanation of the project for a
    university demonstration.

------------------------------------------------------------------------

## 8. Responsible Use and Verification

AI assistance can be useful for explaining unfamiliar technologies,
suggesting implementation approaches, drafting example code, and
diagnosing errors. It does not replace understanding or verification.

For this project, technical claims should be checked against the actual
source code, database records, object-storage contents, processing
outputs, and dashboard behaviour. Any component that has only been
explored or partially implemented should be described as such rather
than presented as completed.

**Project repository:** https://github.com/Stalin-08/INTERNET_NERVE

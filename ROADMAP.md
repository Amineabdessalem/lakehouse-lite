# Roadmap

- [ ] Schema evolution: accept new optional columns in bronze and surface them in silver
- [ ] Slowly changing dimension (SCD type 2) table for customers
- [ ] Partition silver by month and rewrite only touched partitions
- [x] Dated FX table instead of fixed demo rates (order uses the rate valid on its day)
- [ ] Time travel: keep previous silver versions and query `AS OF` a run
- [ ] Orchestration example with a scheduled GitHub Action
- [ ] Benchmark at 10M events: merge time and file sizes

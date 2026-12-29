# Issue #246: environment provisioning research and planning

Historical research and planning notes produced while exploring reusable environment
provisioning for remote executors. They document the problem space, prior art,
experiments, and the implementation plan; some details were refined during review and
implementation (for example, the public config surface was reduced and automatic
runtime-package installation was removed).

- [Research synthesis](explore-environment-provisioning.md)
- [Implementation plan](explore-issue-246-implementation.md)
- [Visual explainer](issue-246-explained.html)
- Detailed research reports:
  - [01 - pytask architecture and seams](reports/01-architecture.md)
  - [02 - Coiled provisioning model](reports/02-coiled.md)
  - [03 - Dask, Nextflow, Snakemake, and HPC containers](reports/03-systems.md)
  - [04 - uv and pixi mechanics and experiments](reports/04-env-mechanics.md)
  - [05 - Source sync, caching, lifecycle, and prior art](reports/05-design-prior-art.md)

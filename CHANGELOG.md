# Changelog

## [0.2.5](https://github.com/orcher-io/sdk-go/compare/v0.2.4...v0.2.5) (2027-01-01)


### Bug Fixes

* **logs:** keep each log line of the core on one line ([#57](https://github.com/orcher-io/sdk-go/issues/57)) ([2ed8527](https://github.com/orcher-io/sdk-go/commit/2ed85275d01515d0a58645c351da06104b75a2c2))

## [0.2.4](https://github.com/orcher-io/sdk-go/compare/v0.2.3...v0.2.4) (2027-01-01)


### Features

* **client:** let a caller name an update's ID ([#55](https://github.com/orcher-io/sdk-go/issues/55)) ([9db95f2](https://github.com/orcher-io/sdk-go/commit/9db95f2b81e79274d2b269c8e0f9cc5cfe25c761))
* **deps:** move to sdk-core 0.30.1 ([#49](https://github.com/orcher-io/sdk-go/issues/49)) ([94dd65b](https://github.com/orcher-io/sdk-go/commit/94dd65b0fae0182e5e7223ebd641fd175dab4e77))
* read connection settings from the environment ([#52](https://github.com/orcher-io/sdk-go/issues/52)) ([4b75377](https://github.com/orcher-io/sdk-go/commit/4b753772acf586c0afb8501d7f6561873bdbc626))
* **worker:** report what a worker's calls to the engine did ([#54](https://github.com/orcher-io/sdk-go/issues/54)) ([3ac64be](https://github.com/orcher-io/sdk-go/commit/3ac64be7a4b5ef01159b80064c56d0b658f66817))
* **workflow:** tell when a run started and how long it has taken ([#53](https://github.com/orcher-io/sdk-go/issues/53)) ([70e7de0](https://github.com/orcher-io/sdk-go/commit/70e7de03896dda39d489900aecb74a14c7555126))

## [0.2.3](https://github.com/orcher-io/sdk-go/compare/v0.2.2...v0.2.3) (2026-12-30)


### Bug Fixes

* **worker:** log why a task attempt failed ([#46](https://github.com/orcher-io/sdk-go/issues/46)) ([1dfc6a7](https://github.com/orcher-io/sdk-go/commit/1dfc6a7445d46262c4134aaef8c11f3faf00826c))

## [0.2.2](https://github.com/orcher-io/sdk-go/compare/v0.2.1...v0.2.2) (2026-12-29)


### Features

* **deps:** move to sdk-core 0.30.0 ([#45](https://github.com/orcher-io/sdk-go/issues/45)) ([b53da49](https://github.com/orcher-io/sdk-go/commit/b53da49d84e99c561fb20897f9d732f9bcf9c5d9))
* **orcherotel:** trace and measure workers with OpenTelemetry ([#42](https://github.com/orcher-io/sdk-go/issues/42)) ([e278cad](https://github.com/orcher-io/sdk-go/commit/e278cade1f58eff225b6ac45842aa7bb6c4ef703))
* **worker:** add a ready-made logging interceptor ([#41](https://github.com/orcher-io/sdk-go/issues/41)) ([643a197](https://github.com/orcher-io/sdk-go/commit/643a197eebabdf20ae8c05ddf944943664e47ffc))
* **worker:** let a worker choose the stream transport ([#37](https://github.com/orcher-io/sdk-go/issues/37)) ([533ffce](https://github.com/orcher-io/sdk-go/commit/533ffcefb02f2d0f76aa99b23de19c395e1fd38d))


### Documentation

* add the license to the contributor guide and the README ([#40](https://github.com/orcher-io/sdk-go/issues/40)) ([eae5471](https://github.com/orcher-io/sdk-go/commit/eae5471e70b4de48b2bdfcc5f82de405da9cc36b))
* guide contributors through building and testing the Go SDK ([#33](https://github.com/orcher-io/sdk-go/issues/33)) ([9ea7b14](https://github.com/orcher-io/sdk-go/commit/9ea7b141c6c395b1f1016415e79900b942fcae0c))

## [0.2.1](https://github.com/orcher-io/sdk-go/compare/v0.2.0...v0.2.1) (2026-12-28)


### Bug Fixes

* **deps:** move to sdk-core 0.29.2 and run the shared contract scenarios ([#34](https://github.com/orcher-io/sdk-go/issues/34)) ([5189d54](https://github.com/orcher-io/sdk-go/commit/5189d54e5865cde1108bce037c1c53c884c62b15))
* **workflows:** deliver every event sent to a child workflow ([#35](https://github.com/orcher-io/sdk-go/issues/35)) ([d1062a9](https://github.com/orcher-io/sdk-go/commit/d1062a9593a769ed848f53a9da8cc5c3f971616f))

## [0.2.0](https://github.com/orcher-io/sdk-go/compare/v0.1.2...v0.2.0) (2026-12-28)


### ⚠ BREAKING CHANGES

* **workflow:** remove the session options nothing reads ([#27](https://github.com/orcher-io/sdk-go/issues/27))

### Features

* **client:** manage namespaces ([#32](https://github.com/orcher-io/sdk-go/issues/32)) ([dcab233](https://github.com/orcher-io/sdk-go/commit/dcab2336aa37ccb15bf6c5444214454c9da1cc54))
* **deps:** move to sdk-core 0.29.0 ([#24](https://github.com/orcher-io/sdk-go/issues/24)) ([3af9fb7](https://github.com/orcher-io/sdk-go/commit/3af9fb75a8d3e37a9b0e6d3e9c14fb26e53d36b7))
* **deps:** move to sdk-core 0.29.1 ([#30](https://github.com/orcher-io/sdk-go/issues/30)) ([c92a7fe](https://github.com/orcher-io/sdk-go/commit/c92a7fe011f9af40f97f384618ccc15ddd087b4e))
* refuse payloads that are not encrypted when asked ([#25](https://github.com/orcher-io/sdk-go/issues/25)) ([e56d393](https://github.com/orcher-io/sdk-go/commit/e56d39357bbf10b3a704ddd2f6f57f1d7166c848))
* **testing:** replay the histories of real runs in a test ([#31](https://github.com/orcher-io/sdk-go/issues/31)) ([ff49357](https://github.com/orcher-io/sdk-go/commit/ff493575d762ff18c70199137b6de7546465e1f3))
* **worker:** write the core's log lines to the worker's logger ([#26](https://github.com/orcher-io/sdk-go/issues/26)) ([a8cbbd9](https://github.com/orcher-io/sdk-go/commit/a8cbbd90947a1a55509104a7cde19006b248bddf))
* **workflow:** remove the session options nothing reads ([#27](https://github.com/orcher-io/sdk-go/issues/27)) ([19b14a1](https://github.com/orcher-io/sdk-go/commit/19b14a1d77f16f9f7d6ef77a6e3406825a99eb1b))


### Documentation

* link the Discord server ([#22](https://github.com/orcher-io/sdk-go/issues/22)) ([197bdf2](https://github.com/orcher-io/sdk-go/commit/197bdf2eafad3943f7b8388eb560c99c8859ce41))

## [0.1.2](https://github.com/orcher-io/sdk-go/compare/v0.1.1...v0.1.2) (2026-12-25)


### Bug Fixes

* describe settings in one short line when they are printed ([#20](https://github.com/orcher-io/sdk-go/issues/20)) ([f35aa7b](https://github.com/orcher-io/sdk-go/commit/f35aa7beba300a81fa1e05edb54d75d143e11746))

## [0.1.1](https://github.com/orcher-io/sdk-go/compare/v0.1.0...v0.1.1) (2026-12-24)


### Features

* **deps:** move to sdk-core 0.28.1 ([#19](https://github.com/orcher-io/sdk-go/issues/19)) ([4601411](https://github.com/orcher-io/sdk-go/commit/4601411560de58ca814e2b7c208e5d420593bd59))


### Changes

* move internals and tests out of the root folder ([#16](https://github.com/orcher-io/sdk-go/issues/16)) ([29583a5](https://github.com/orcher-io/sdk-go/commit/29583a5dc2d32216b241be015da9eecdbd75d053))
* move the run engine and the tests out of the root folder ([29583a5](https://github.com/orcher-io/sdk-go/commit/29583a5dc2d32216b241be015da9eecdbd75d053))

## 0.1.0 (2026-12-23)


### Features

* actors, sessions and streams ([423a8f8](https://github.com/orcher-io/sdk-go/commit/423a8f816f2b2275591b9f4b4cd1c9803fc9a152))
* build the core library into the program ([#12](https://github.com/orcher-io/sdk-go/issues/12)) ([419c29e](https://github.com/orcher-io/sdk-go/commit/419c29ed5e52578badf9923121555c765c417207))
* client, tasks and workflows ([46cfbf1](https://github.com/orcher-io/sdk-go/commit/46cfbf1dd7a4815cb00b52bb4b0b649877339e0c))
* events, child workflows, queries, updates, patches and restarts ([f07e405](https://github.com/orcher-io/sdk-go/commit/f07e405e5751814c6be60580509bddd384b7d121))
* load the core library without cgo ([3c1eb55](https://github.com/orcher-io/sdk-go/commit/3c1eb55155ce10fac91c1c9c38ae102d29237e25))
* plugins, interceptors, encryption and compression ([dccbd2a](https://github.com/orcher-io/sdk-go/commit/dccbd2aad5fcd6af45308fd449e0674c2954eadb))
* speak the core library's finished C interface ([41126cf](https://github.com/orcher-io/sdk-go/commit/41126cfe5202820475132015172897271733b5aa))
* test workflows, tasks and actors in memory ([76e8258](https://github.com/orcher-io/sdk-go/commit/76e8258ebe9c229c5439c9077b9382f37a5da683))


### Documentation

* README, package documentation and examples ([f9a3a77](https://github.com/orcher-io/sdk-go/commit/f9a3a7749819eccb6880d363524f90c6eed404ed))

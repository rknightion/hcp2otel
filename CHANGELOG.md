# Changelog

## [0.3.3](https://github.com/rknightion/hcp2otel/compare/v0.3.2...v0.3.3) (2026-12-23)


### Bug Fixes

* **app:** attribute lazy audit results to the resolved partition ([#267](https://github.com/rknightion/hcp2otel/issues/267)) ([69d93a1](https://github.com/rknightion/hcp2otel/commit/69d93a181f901694b51ed4befa60123edfb21854))
* **audit:** drain the outbox during upstream pagination ([#260](https://github.com/rknightion/hcp2otel/issues/260)) ([d46de10](https://github.com/rknightion/hcp2otel/commit/d46de106bb537e8423d460d65276cadbc5863671))
* **cost:** preserve unresolved work on batch cancellation ([#254](https://github.com/rknightion/hcp2otel/issues/254)) ([af0b781](https://github.com/rknightion/hcp2otel/commit/af0b7815b50e85a281935fd1aef58ee17a9bdeb2))
* **metrics:** report the last successful job completion ([#259](https://github.com/rknightion/hcp2otel/issues/259)) ([a929395](https://github.com/rknightion/hcp2otel/commit/a929395b8b7210dcf75d84f42e495662863dcbdf))
* **telemetry:** generate the metric reference from the service catalogue ([#256](https://github.com/rknightion/hcp2otel/issues/256)) ([075a915](https://github.com/rknightion/hcp2otel/commit/075a9150f6c641627426c7c7d0ac98b16849c82a))


### Performance

* **outbox:** bound mixed stream reads and resume by sequence ([#258](https://github.com/rknightion/hcp2otel/issues/258)) ([e083d78](https://github.com/rknightion/hcp2otel/commit/e083d780da0476d05c5ddd347f0f0b98fd92e08e))


### Refactoring

* **checkpoint:** centralise the page commit work guard ([#255](https://github.com/rknightion/hcp2otel/issues/255)) ([37b229e](https://github.com/rknightion/hcp2otel/commit/37b229e5c69e0bbd358f6b48d0d86ccc83976cf1))
* **config:** share OTLP signal resolution ([#261](https://github.com/rknightion/hcp2otel/issues/261)) ([5db9ea0](https://github.com/rknightion/hcp2otel/commit/5db9ea013fc797d3444bd2802814da7d62e5a93a))
* **telemetry:** resolve collector dimensions in the catalogue ([#262](https://github.com/rknightion/hcp2otel/issues/262)) ([9019a72](https://github.com/rknightion/hcp2otel/commit/9019a72c5d96a6724edd879715d0d1c7a51d148d))
* **telemetry:** share observation series ordering ([#264](https://github.com/rknightion/hcp2otel/issues/264)) ([001b475](https://github.com/rknightion/hcp2otel/commit/001b4755792dc68880f368afa76c04b45f402544))
* **terraform:** share collector timestamp primitives ([#266](https://github.com/rknightion/hcp2otel/issues/266)) ([5107fa7](https://github.com/rknightion/hcp2otel/commit/5107fa75f4c312da603b69bc1c0bd6048f1387a5))
* **terraform:** share first-page list options ([#263](https://github.com/rknightion/hcp2otel/issues/263)) ([da6dc7b](https://github.com/rknightion/hcp2otel/commit/da6dc7b4615fc7f2b456f4586d01ebfea0e88ffa))
* **terraform:** share optional inventory lookup ([#265](https://github.com/rknightion/hcp2otel/issues/265)) ([390e60e](https://github.com/rknightion/hcp2otel/commit/390e60ee206f8cbee68ea9056fb707d7c76552ac))
* **transport:** build organisation clients once ([#257](https://github.com/rknightion/hcp2otel/issues/257)) ([536014a](https://github.com/rknightion/hcp2otel/commit/536014ab884e90c8af1f1eae8d6c8952464de04e))

## [0.3.2](https://github.com/rknightion/hcp2otel/compare/v0.3.1...v0.3.2) (2026-12-23)


### Bug Fixes

* **cost:** keep runs of workspaces newer than the inventory ([#251](https://github.com/rknightion/hcp2otel/issues/251)) ([27c9818](https://github.com/rknightion/hcp2otel/commit/27c981804837d2f7c6be10abebd9a30d1b2c857a))

## [0.3.1](https://github.com/rknightion/hcp2otel/compare/v0.3.0...v0.3.1) (2026-12-23)


### Bug Fixes

* **app:** trust the inventory for three of its configured intervals ([#249](https://github.com/rknightion/hcp2otel/issues/249)) ([5c68dd7](https://github.com/rknightion/hcp2otel/commit/5c68dd7e8175c44bace6a874204887951ad97cf9))
* **registry:** publish inventory metrics without waiting for the next registry poll ([#242](https://github.com/rknightion/hcp2otel/issues/242)) ([67a8119](https://github.com/rknightion/hcp2otel/commit/67a81194d6352f024d00848ead1037a84b790248))
* **transport:** treat a 429 with an unusable body as rate limited ([#246](https://github.com/rknightion/hcp2otel/issues/246)) ([5ea087c](https://github.com/rknightion/hcp2otel/commit/5ea087cd998311c2d228db8a7582cc78ad9a93b6))

## [0.3.0](https://github.com/rknightion/hcp2otel/compare/v0.2.1...v0.3.0) (2026-12-22)


### ⚠ BREAKING CHANGES

* use OpenTelemetry and shared names for the exporter's own metrics ([#229](https://github.com/rknightion/hcp2otel/issues/229))
* take the exporter's own metric names from the shared registry ([#227](https://github.com/rknightion/hcp2otel/issues/227))

### Features

* take the exporter's own metric names from the shared registry ([#227](https://github.com/rknightion/hcp2otel/issues/227)) ([e2daa9c](https://github.com/rknightion/hcp2otel/commit/e2daa9cac0f2e56704736d02a08925bd9d8e9452))
* use OpenTelemetry and shared names for the exporter's own metrics ([#229](https://github.com/rknightion/hcp2otel/issues/229)) ([401023d](https://github.com/rknightion/hcp2otel/commit/401023d2f97337747eec15c9aa0c2e9a0329e870))


### Refactoring

* **terraform:** share collector job options and assembly ([#221](https://github.com/rknightion/hcp2otel/issues/221)) ([ff63f36](https://github.com/rknightion/hcp2otel/commit/ff63f36e7dd6016d3607f93593246bdd8f287c11))

## [0.2.1](https://github.com/rknightion/hcp2otel/compare/v0.2.0...v0.2.1) (2026-12-22)


### Bug Fixes

* **deps:** update google.golang.org/genproto/googleapis/rpc digest to 6871568 ([#196](https://github.com/rknightion/hcp2otel/issues/196)) ([0a9d309](https://github.com/rknightion/hcp2otel/commit/0a9d30926d11fadf5fb511056fc1207f98b638b3))
* **otlp:** do not follow redirects on OTLP/HTTP exports ([#209](https://github.com/rknightion/hcp2otel/issues/209)) ([48be646](https://github.com/rknightion/hcp2otel/commit/48be6465bfcecafa02983fa971ba8748b95969ce))

## [0.2.0](https://github.com/rknightion/hcp2otel/releases/tag/v0.2.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* **grafana:** combine seven dashboards into one with eight tabs ([#178](https://github.com/rknightion/hcp2otel/issues/178))
* **telemetry:** report workspace health and module adoption ([#176](https://github.com/rknightion/hcp2otel/issues/176))

### Features

* **access:** organisation membership status counts and run task posture ([#137](https://github.com/rknightion/hcp2otel/issues/137)) ([8a0221c](https://github.com/rknightion/hcp2otel/commit/8a0221ca39187e1ba651b70efe1d9ec67b622c92))
* **access:** project team access level counts ([#146](https://github.com/rknightion/hcp2otel/issues/146)) ([aa8b6a6](https://github.com/rknightion/hcp2otel/commit/aa8b6a66b24991b8d952b70e46eea2cea18451f6))
* **admin:** expose collector health and read-only admin status page ([#22](https://github.com/rknightion/hcp2otel/issues/22)) ([#73](https://github.com/rknightion/hcp2otel/issues/73)) ([c7f01a7](https://github.com/rknightion/hcp2otel/commit/c7f01a71e46358e54c1f61c6b450a4ef4121fbfa))
* **alerts:** tell a stable unavailable capability from a collector outage ([#128](https://github.com/rknightion/hcp2otel/issues/128)) ([d87088d](https://github.com/rknightion/hcp2otel/commit/d87088d28a9ba95274fba14aa18c93f296612c8c))
* **alerts:** warn when readable agent pool has queued work and no online agents ([#81](https://github.com/rknightion/hcp2otel/issues/81)) ([#90](https://github.com/rknightion/hcp2otel/issues/90)) ([07ca8fa](https://github.com/rknightion/hcp2otel/commit/07ca8faeabbe690c9562989a72614d4e6941912b))
* **app,config:** wire all optional collectors into YAML config and service composition ([#83](https://github.com/rknightion/hcp2otel/issues/83)) ([#96](https://github.com/rknightion/hcp2otel/issues/96)) ([87999f1](https://github.com/rknightion/hcp2otel/commit/87999f19eab4eb649fa06cc022b8ddf5f82f85fd))
* **app:** wire service composition, CLI and end-to-end offline proof ([#12](https://github.com/rknightion/hcp2otel/issues/12)) ([#71](https://github.com/rknightion/hcp2otel/issues/71)) ([c0d6bd5](https://github.com/rknightion/hcp2otel/commit/c0d6bd51b07f7ecc3165ea5d5b2ae364a1cbe2cc))
* **assessments:** report disabled workspaces as result=disabled, not unknown ([#119](https://github.com/rknightion/hcp2otel/issues/119)) ([36c6031](https://github.com/rknightion/hcp2otel/commit/36c6031c385bc7a0426a15f33a98893a290f68eb))
* **audit:** count audit events by resource type and action ([#136](https://github.com/rknightion/hcp2otel/issues/136)) ([7713b10](https://github.com/rknightion/hcp2otel/commit/7713b10c159bd42e48030f34e033e23006577eb5))
* **dashboards:** panels for the new workspace, run, access, audit and failure-class families ([#143](https://github.com/rknightion/hcp2otel/issues/143)) ([3d3be37](https://github.com/rknightion/hcp2otel/commit/3d3be37614308812c36ec0e3009f3f7b45f0c65a))
* **deploy:** add static builds, hardened container, Compose and systemd unit ([#29](https://github.com/rknightion/hcp2otel/issues/29)) ([#72](https://github.com/rknightion/hcp2otel/issues/72)) ([748be7e](https://github.com/rknightion/hcp2otel/commit/748be7edcde9c4b31ff359d1e86f9b1a3a48e224))
* **grafana:** combine seven dashboards into one with eight tabs ([#178](https://github.com/rknightion/hcp2otel/issues/178)) ([44df4a2](https://github.com/rknightion/hcp2otel/commit/44df4a28d5d2ec2c8f7d429f55cb468c61db3ccf))
* **helm:** ship single-writer Helm chart with schema and policy guards ([#30](https://github.com/rknightion/hcp2otel/issues/30)) ([#76](https://github.com/rknightion/hcp2otel/issues/76)) ([b5c059e](https://github.com/rknightion/hcp2otel/commit/b5c059eb9b208e39775cf537f3c1638260c5bc2c))
* **inventory:** Terraform version spread and workspace workflow type ([#145](https://github.com/rknightion/hcp2otel/issues/145)) ([926a80a](https://github.com/rknightion/hcp2otel/commit/926a80a6d8e24f26f818cb8949732f27b49eafb0))
* **inventory:** workspace KPIs, idle age band and setting posture from the workspaces read ([#133](https://github.com/rknightion/hcp2otel/issues/133)) ([6a1429a](https://github.com/rknightion/hcp2otel/commit/6a1429ad50ef370a6322b2cb81e2377090ccc11f))
* **observability:** add Grafana dashboards and portable Prometheus alert rules ([#31](https://github.com/rknightion/hcp2otel/issues/31)) ([#77](https://github.com/rknightion/hcp2otel/issues/77)) ([67b6e6d](https://github.com/rknightion/hcp2otel/commit/67b6e6da99bca24ec9cb0ada66f0c204dd7fff69))
* **otlp:** count refused log batches and allow static resource attributes ([#167](https://github.com/rknightion/hcp2otel/issues/167)) ([aec694f](https://github.com/rknightion/hcp2otel/commit/aec694fa697f5b537459b5008bee1a453cbd572f))
* **policy,access:** collect policy-set outcomes, task-result outcomes, token TTL policies and org/agent tokens ([#46](https://github.com/rknightion/hcp2otel/issues/46)) ([#93](https://github.com/rknightion/hcp2otel/issues/93)) ([3456bd9](https://github.com/rknightion/hcp2otel/commit/3456bd9590918bbe78c5adffa5b4b1ea315f0b9f))
* **proof:** prove 10k-workspace scale, recovery and 5-surface privacy offline ([#32](https://github.com/rknightion/hcp2otel/issues/32)) ([#80](https://github.com/rknightion/hcp2otel/issues/80)) ([675afcd](https://github.com/rknightion/hcp2otel/commit/675afcd06914fbd0c092c73e093d8f41210632d0))
* **release:** configure release-please, GoReleaser and gated release workflow ([#34](https://github.com/rknightion/hcp2otel/issues/34)) ([#78](https://github.com/rknightion/hcp2otel/issues/78)) ([c7f820e](https://github.com/rknightion/hcp2otel/commit/c7f820ee9dd0bf2c8ba009e7d899dc3a484cbac0))
* **runs:** oldest active run age by phase and run creations by source ([#139](https://github.com/rknightion/hcp2otel/issues/139)) ([8200edc](https://github.com/rknightion/hcp2otel/commit/8200edcf86c9c748d13d1a0be9ead496e4573470))
* **stacks,governance:** collect stack deployments/approvals, recoverable items, workspace transfers and HYOK status ([#47](https://github.com/rknightion/hcp2otel/issues/47)) ([#94](https://github.com/rknightion/hcp2otel/issues/94)) ([e67e43d](https://github.com/rknightion/hcp2otel/commit/e67e43d81f5739b00509669c550d1944b4be6b96))
* **subscription:** collect organization subscription ceilings and feature-sets ([#44](https://github.com/rknightion/hcp2otel/issues/44)) ([#91](https://github.com/rknightion/hcp2otel/issues/91)) ([4b6dde9](https://github.com/rknightion/hcp2otel/commit/4b6dde961b3736d0e5ec102a3fa18cd206b951de))
* **telemetry:** report workspace health and module adoption ([#176](https://github.com/rknightion/hcp2otel/issues/176)) ([d7c5aaa](https://github.com/rknightion/hcp2otel/commit/d7c5aaaec9338d9f27afdf044273e1deabb4bd6b))
* **terraform/access:** collect teams, grants, memberships, and token expiry windows ([#20](https://github.com/rknightion/hcp2otel/issues/20)) ([#65](https://github.com/rknightion/hcp2otel/issues/65)) ([62f2f56](https://github.com/rknightion/hcp2otel/commit/62f2f567822692940ec30d71ab4474d3badd75aa))
* **terraform/assessments:** collect drift and health assessment coverage ([#13](https://github.com/rknightion/hcp2otel/issues/13)) ([#64](https://github.com/rknightion/hcp2otel/issues/64)) ([472e23f](https://github.com/rknightion/hcp2otel/commit/472e23f4dfb06e3f11c18f15cbd9466082213918))
* **terraform/cost:** export cost estimate coverage and opt-in signed deltas ([#17](https://github.com/rknightion/hcp2otel/issues/17)) ([#68](https://github.com/rknightion/hcp2otel/issues/68)) ([8bf77d5](https://github.com/rknightion/hcp2otel/commit/8bf77d5447a612021950dc0074458c03bceb52c6))
* **terraform/governance:** add workspace governance and integration health collector ([#25](https://github.com/rknightion/hcp2otel/issues/25)) ([#63](https://github.com/rknightion/hcp2otel/issues/63)) ([6861a93](https://github.com/rknightion/hcp2otel/commit/6861a93a80d138f7173acbc11e85ca77bda3cb8c))
* **terraform/policy:** cover policy checks, evaluations and run tasks ([#16](https://github.com/rknightion/hcp2otel/issues/16)) ([#70](https://github.com/rknightion/hcp2otel/issues/70)) ([c683021](https://github.com/rknightion/hcp2otel/commit/c6830211e076b19ba1993a42f1a6fda3c9d9ef98))
* **terraform/registry:** measure private registry and dependency adoption ([#24](https://github.com/rknightion/hcp2otel/issues/24)) ([#66](https://github.com/rknightion/hcp2otel/issues/66)) ([5cee991](https://github.com/rknightion/hcp2otel/commit/5cee9912aba021960e36dc831446f69bad85b042))
* **terraform/rundetail:** collect plan, apply and configuration version metadata ([#15](https://github.com/rknightion/hcp2otel/issues/15)) ([#69](https://github.com/rknightion/hcp2otel/issues/69)) ([72e8bd9](https://github.com/rknightion/hcp2otel/commit/72e8bd99390dec73f34cb4fcc497da24cbf633da))
* **terraform/runs:** track run history, transitions, durations and outcomes ([#11](https://github.com/rknightion/hcp2otel/issues/11)) ([#67](https://github.com/rknightion/hcp2otel/issues/67)) ([2bb5fb9](https://github.com/rknightion/hcp2otel/commit/2bb5fb938c4dd5290a9c923fab3cbc01b17995e6))
* **terraform/stacks:** collect Stacks deployment health and resource totals ([#23](https://github.com/rknightion/hcp2otel/issues/23)) ([#62](https://github.com/rknightion/hcp2otel/issues/62)) ([a83932b](https://github.com/rknightion/hcp2otel/commit/a83932b73bed76f3188b2095694df709a87dcc68))
* **terraform/state:** poll safe state metadata and resource trends ([#26](https://github.com/rknightion/hcp2otel/issues/26)) ([#61](https://github.com/rknightion/hcp2otel/issues/61)) ([8141832](https://github.com/rknightion/hcp2otel/commit/8141832d1657910046a6e954a453ef4ece8b7426))
* **transport:** approve read-only GET routes for follow-up collectors ([#89](https://github.com/rknightion/hcp2otel/issues/89)) ([c03d04f](https://github.com/rknightion/hcp2otel/commit/c03d04f6e60820c97325681d28bab191445da815))
* **vcs:** collect organization VCS events, OAuth clients and GitHub App health ([#45](https://github.com/rknightion/hcp2otel/issues/45)) ([#92](https://github.com/rknightion/hcp2otel/issues/92)) ([1b0bb96](https://github.com/rknightion/hcp2otel/commit/1b0bb96cb5450818a40a733ba93abd26d3bb9d5d))
* **webhooks:** accept signed Terraform notifications as polling hints ([#19](https://github.com/rknightion/hcp2otel/issues/19)) ([#74](https://github.com/rknightion/hcp2otel/issues/74)) ([bc41a52](https://github.com/rknightion/hcp2otel/commit/bc41a521f09fd9ac832d4ee41da328183260d4e4))


### Bug Fixes

* **access:** skip membership counts without can-manage-users ([#142](https://github.com/rknightion/hcp2otel/issues/142)) ([e093c65](https://github.com/rknightion/hcp2otel/commit/e093c65e7daa885d419966692e575b99cae5d86b))
* **access:** treat a 404 on the organisation token read as unknown, not denied ([#135](https://github.com/rknightion/hcp2otel/issues/135)) ([8cbecb9](https://github.com/rknightion/hcp2otel/commit/8cbecb93c37ea30452319e1f94e14ddbd1698bd3))
* **admin:** join the job failure class to name-only organisation partitions ([#149](https://github.com/rknightion/hcp2otel/issues/149)) ([76a9efa](https://github.com/rknightion/hcp2otel/commit/76a9efa7b0d2362a032240b6c00aefc6f9ac49b8))
* **agents:** emit pool queued_runs and saturation from the runs snapshot ([#110](https://github.com/rknightion/hcp2otel/issues/110)) ([ca6c70a](https://github.com/rknightion/hcp2otel/commit/ca6c70a575fd54eb2fbad7537eef3c944d68e3ec))
* **assessments:** assess workspaces of enforcing organisations and report all-disabled as healthy ([#104](https://github.com/rknightion/hcp2otel/issues/104)) ([e2c26c9](https://github.com/rknightion/hcp2otel/commit/e2c26c9190ce99eb496138676f36fc51997ddc6f))
* **collectors:** never publish the configured organisation name as hcp_organization_id ([#112](https://github.com/rknightion/hcp2otel/issues/112)) ([e0f9453](https://github.com/rknightion/hcp2otel/commit/e0f9453cef1f400fce091621e0ec630ed127d827))
* **dashboards:** count exporter instances from OTLP target_info as well ([#117](https://github.com/rknightion/hcp2otel/issues/117)) ([e73f337](https://github.com/rknightion/hcp2otel/commit/e73f3370d0378eed51e6c5f6696447efaf876ee3))
* **deploy:** count pending runs in queue alert and render collection timestamps as dates ([#102](https://github.com/rknightion/hcp2otel/issues/102)) ([b3beec5](https://github.com/rknightion/hcp2otel/commit/b3beec5bc2b062c3dc602fb544ba5a654b316b82))
* **deps:** update google.golang.org/genproto/googleapis/rpc digest to 5f09e1c ([#99](https://github.com/rknightion/hcp2otel/issues/99)) ([b3de9c0](https://github.com/rknightion/hcp2otel/commit/b3de9c0a1a718c38a33db25321a01a231ba1f84b))
* **nativemetrics:** accept the metric family names HashiCorp documents today ([#130](https://github.com/rknightion/hcp2otel/issues/130)) ([b918316](https://github.com/rknightion/hcp2otel/commit/b918316c6a79173f637a2f761b40523b242fb770))
* **otlp:** export gauges with the export time so slow collectors stay queryable ([#116](https://github.com/rknightion/hcp2otel/issues/116)) ([c0c4df3](https://github.com/rknightion/hcp2otel/commit/c0c4df38f8063212330480954dd489b446be857e))
* **otlp:** order the final snapshot export after queued metric views ([#131](https://github.com/rknightion/hcp2otel/issues/131)) ([1763b8d](https://github.com/rknightion/hcp2otel/commit/1763b8d7e8804d48ec8782a722f2104faa042b6d))
* **release:** decouple docs/release.md cosign identity from Renovate workflow SHA bumps ([#97](https://github.com/rknightion/hcp2otel/issues/97)) ([54934d1](https://github.com/rknightion/hcp2otel/commit/54934d1af65673ad6f927717edfaec2c8b2c34fa))
* **scheduler:** label request counters with the immutable organisation id ([#103](https://github.com/rknightion/hcp2otel/issues/103)) ([4eaa682](https://github.com/rknightion/hcp2otel/commit/4eaa6827018ddab3ab28cb1cef5d970849de69f1))
* **snapshot:** drop name-labelled persisted counters once on upgrade ([#129](https://github.com/rknightion/hcp2otel/issues/129)) ([9b94f74](https://github.com/rknightion/hcp2otel/commit/9b94f74e50c1a2a1086ff261792ae7c25b15c9df))
* **transport:** template all approved routes and classify a stable stacks 404 as unavailable ([#105](https://github.com/rknightion/hcp2otel/issues/105)) ([fe39832](https://github.com/rknightion/hcp2otel/commit/fe39832ac2fcd5bf44d94354c1bf004ed88872ee))


### Refactoring

* **scheduler:** drop the PartitionJobID fallback in Trigger ([#151](https://github.com/rknightion/hcp2otel/issues/151)) ([e9af5eb](https://github.com/rknightion/hcp2otel/commit/e9af5eb515bdabfd6fb8c4d64de2b961908d1650))
* **scheduler:** key organisation jobs without the organisation name ([#147](https://github.com/rknightion/hcp2otel/issues/147)) ([1463fea](https://github.com/rknightion/hcp2otel/commit/1463fea2de20fc75bc7940fe1146c949a2c2c298))

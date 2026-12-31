# Changelog

## [0.4.1](https://github.com/softvasco/outbox-kit/compare/v0.4.0...v0.4.1) (2026-12-31)


### Bug Fixes

* **sample:** make the load script executable ([901436c](https://github.com/softvasco/outbox-kit/commit/901436c0af28a9f3d6f1d3fc814d30f5d627a599))


### Performance Improvements

* **sample:** load test, and a relay that keeps up with it ([5c3c0ab](https://github.com/softvasco/outbox-kit/commit/5c3c0abfec7938e370ad848408945d6005b1f2a0))
* **sample:** mark ten sent messages at a time ([7580be4](https://github.com/softvasco/outbox-kit/commit/7580be488b3849f0be0e1e148290f5f36ebb7e46))

## [0.4.0](https://github.com/softvasco/outbox-kit/compare/v0.3.0...v0.4.0) (2026-12-30)


### Features

* **eventgrid:** add an Azure Event Grid transport ([8215c76](https://github.com/softvasco/outbox-kit/commit/8215c76e953df9389ccdaa04565f9bd9d7e217f8))
* **eventgrid:** publish outbox messages as CloudEvents ([8cc1a09](https://github.com/softvasco/outbox-kit/commit/8cc1a09ef8be8834fa5874b733b3c7fa8843724b))


### Bug Fixes

* **metrics:** counters and buckets that add up in Prometheus ([bf23fdc](https://github.com/softvasco/outbox-kit/commit/bf23fdca917ea4d46a26f8a9c2c9be9ce70ad9ef))
* **metrics:** start counters at zero, narrower slow buckets ([dd04ec3](https://github.com/softvasco/outbox-kit/commit/dd04ec3d7e07ab507473b2d5a4e298a5f158cc4e))

## [0.3.0](https://github.com/softvasco/outbox-kit/compare/v0.2.0...v0.3.0) (2026-12-26)


### Features

* **dispatcher:** mark sent messages in groups ([db3763e](https://github.com/softvasco/outbox-kit/commit/db3763e154bf294892dc4fffa9d42c144ce1ddf7))
* **dispatcher:** mark sent messages in groups when asked ([d8892a4](https://github.com/softvasco/outbox-kit/commit/d8892a46ad276a5103c2b0b85d7012579cc751c4))
* **stores:** mark several messages in one statement ([f6b9b39](https://github.com/softvasco/outbox-kit/commit/f6b9b397ea2fac7bbd39d4b29857b0720ea5c5da))

## [0.2.0](https://github.com/softvasco/outbox-kit/compare/v0.1.0...v0.2.0) (2026-12-22)


### Features

* **efcore:** map the outbox indexes in the model ([a058434](https://github.com/softvasco/outbox-kit/commit/a05843441e63ddd2a399e93ac0c6fb414c707ffd))
* **schema:** ship the table scripts with their indexes ([4947651](https://github.com/softvasco/outbox-kit/commit/49476519e747adfd3e85c7fc62f28d5a1e5a5711))
* **schema:** ship the tables with their indexes ([6be72b9](https://github.com/softvasco/outbox-kit/commit/6be72b9565336c2d29634ad651cecd561133477b))


### Bug Fixes

* keep creation order for messages made in the same instant ([2cdb66e](https://github.com/softvasco/outbox-kit/commit/2cdb66ec89187951ddba42768c1073db3f9de0ca))
* keep creation order for messages made in the same instant ([44b9e1c](https://github.com/softvasco/outbox-kit/commit/44b9e1cfdc416858173956a024fb9d4530b50053))
* **sqlserver:** skip held rows when an index drives cleanup ([1ec91ab](https://github.com/softvasco/outbox-kit/commit/1ec91ab165e9c1898b7f24fac775ab3a6bcf0e86))

## 0.1.0 (2026-12-18)


### Features

* add a health check on the oldest pending message ([a26e9d7](https://github.com/softvasco/outbox-kit/commit/a26e9d7adbd5d61ab31b74402eb2ce0a972e0857))
* add a health check on the oldest pending message ([5172f02](https://github.com/softvasco/outbox-kit/commit/5172f024c45193c58e4ca6be8188456b87afec2a))
* **aspnetcore:** add endpoints to manage dead letters ([6e58671](https://github.com/softvasco/outbox-kit/commit/6e58671c9b7e29c137773c85c5395d6578af491f))
* carry trace context from the saving request to the consumer ([d88032e](https://github.com/softvasco/outbox-kit/commit/d88032ef996abdf0a052e1dd4fea640b5774834b))
* claim outbox batches safely across instances ([b50b13a](https://github.com/softvasco/outbox-kit/commit/b50b13a4da6e2333b961f8a1f5760b779219b009))
* core outbox model ([9d14500](https://github.com/softvasco/outbox-kit/commit/9d14500c36c1736bb22476e3a569372e894ddbc4))
* **core:** count sends, failures and dead letters, time each dispatch ([e4b123f](https://github.com/softvasco/outbox-kit/commit/e4b123f170d16ee1c9bf766ff4eeb80643442ae0))
* **core:** keep the producer's trace context with each message ([7173151](https://github.com/softvasco/outbox-kit/commit/7173151ffdd4fe6fc9809f81229d0b7b585d8830))
* **core:** pending and oldest message gauges from a backlog monitor ([752e9b8](https://github.com/softvasco/outbox-kit/commit/752e9b8f501376fdedf7fe51e29fac6ba32ef688))
* **core:** trace each send under the span that saved the message ([35b1489](https://github.com/softvasco/outbox-kit/commit/35b14899f7fbc143354d3ed109a61e6e38f83e93))
* **dispatch:** claim a batch for a while instead of just reading it ([09772a9](https://github.com/softvasco/outbox-kit/commit/09772a99e008d3c45733a9daf7eb186e0ad96205))
* **dispatcher:** log each failed send and dead letter with its message ([3ab957c](https://github.com/softvasco/outbox-kit/commit/3ab957cd49790e8a854c0e85afd004bc00e38adf))
* **dispatcher:** log failed sends and dead letters per message ([3e6045c](https://github.com/softvasco/outbox-kit/commit/3e6045c2c9df69154500b539cfc355df9aef75ad))
* **dispatch:** hosted dispatcher with a polling interval ([d59b0d9](https://github.com/softvasco/outbox-kit/commit/d59b0d980c5a33ccdc11d8c8f9297354d0b0daa3))
* **dispatch:** poll the outbox from a hosted service ([a8d7d0c](https://github.com/softvasco/outbox-kit/commit/a8d7d0c8a0a82366014695b90ffb32d742a35901))
* **dispatch:** register the dispatcher with AddOutboxDispatcher ([9d2085d](https://github.com/softvasco/outbox-kit/commit/9d2085dc96c6e37a9decd25b706746c9a5a8109e))
* **dispatch:** retries with backoff and a dead-letter state ([30a7b74](https://github.com/softvasco/outbox-kit/commit/30a7b74fc43f9e4b32a466be7507a7954e4cb8f3))
* **dispatch:** retry failed sends with backoff, park after max attempts ([986cec7](https://github.com/softvasco/outbox-kit/commit/986cec75b3f011e6ead343cc653dc7283624c841))
* **dispatch:** send one batch from the store to a transport ([4998c02](https://github.com/softvasco/outbox-kit/commit/4998c02c696b21332a599f7aa2d76e3992c385a6))
* **efcore:** enqueue through the dbcontext change tracker ([38f5e43](https://github.com/softvasco/outbox-kit/commit/38f5e43130e18bee878e6e4ce1d4b8d150ddc7e9))
* **efcore:** map outbox messages in the dbcontext model ([68f808f](https://github.com/softvasco/outbox-kit/commit/68f808fd79bf9d876ead4fa8cadf2ee005aaace7))
* **efcore:** map the claim and dispatch columns ([25afd95](https://github.com/softvasco/outbox-kit/commit/25afd95b5592a5d5fb9f0c6614cc7a3d6241c2be))
* **efcore:** save messages entities raise during savechanges ([3731b23](https://github.com/softvasco/outbox-kit/commit/3731b2312cda78b3fcc5b741073d7e79780d319a))
* **efcore:** save messages entities raise during savechanges ([5c9942c](https://github.com/softvasco/outbox-kit/commit/5c9942cd7ee045f64cb6c0b098b075a48f4576da))
* **efcore:** save outbox messages with the dbcontext ([9740ed1](https://github.com/softvasco/outbox-kit/commit/9740ed1b3901ea7a45f7fe8cb50e1f59bd1fe627))
* endpoints to list, retry and discard dead letters ([39387b2](https://github.com/softvasco/outbox-kit/commit/39387b2aaf35b153f5bc058d68550d25258310a1))
* health check that reports a stalled dispatcher ([9a020e4](https://github.com/softvasco/outbox-kit/commit/9a020e4ef45754e4c70f03ad9b9c9f601828c3c9))
* health check that reports a stalled dispatcher ([3cd2dbf](https://github.com/softvasco/outbox-kit/commit/3cd2dbf8f84c2c9632db7d01e9aa430a7ab4c1e3))
* **inbox:** background cleanup of old inbox rows ([785d882](https://github.com/softvasco/outbox-kit/commit/785d882d0d7b1c84e0b70f96aa68638c8d807628))
* **inbox:** clean up old inbox rows ([4fc4e5c](https://github.com/softvasco/outbox-kit/commit/4fc4e5cc778bda91b4d8a15a12dfc5581a09c98b))
* **inbox:** delete old handled rows in small batches ([3713a4c](https://github.com/softvasco/outbox-kit/commit/3713a4c8918b203702b1fddd98692e104d8751fd))
* **inbox:** park messages a consumer can't handle ([7106460](https://github.com/softvasco/outbox-kit/commit/7106460ff9d62644b8a9cedae74ad48701b360c0))
* **inbox:** park poison messages and replay them ([09d81b0](https://github.com/softvasco/outbox-kit/commit/09d81b04b4142cfcd81f4b7a2609ed6665e50bc2))
* **inbox:** record handled messages per consumer ([35ec304](https://github.com/softvasco/outbox-kit/commit/35ec304a2750367f2607e97c6368c1ecfcb0f1c3))
* **inbox:** record handled messages per consumer ([ad41e48](https://github.com/softvasco/outbox-kit/commit/ad41e48f2d5111653885f52c7a92445c0ecca546))
* **inbox:** replay a parked message through the inbox ([782a8f5](https://github.com/softvasco/outbox-kit/commit/782a8f5e3cdbf1ed8f8d27f499963d228d517a03))
* **inbox:** run a handler only for messages not handled yet ([672b35e](https://github.com/softvasco/outbox-kit/commit/672b35ea7df75bac1633f36bfc22ac1e45600533))
* json serializer port and a factory for outbox messages ([c49b528](https://github.com/softvasco/outbox-kit/commit/c49b528f4decada749d49ca1f9bb4a51018b66b9))
* **kafka:** add an idempotent kafka transport ([390c5d4](https://github.com/softvasco/outbox-kit/commit/390c5d4701a65bb42583a5b97f892e121ceb3ac6))
* **kafka:** idempotent kafka transport ([0fab157](https://github.com/softvasco/outbox-kit/commit/0fab15700e159247e9b397855ee48496c851b89a))
* list, retry and discard dead-lettered messages ([e860619](https://github.com/softvasco/outbox-kit/commit/e8606190735d2846bc37484a452db06224895ca3))
* outbox message and a registry of message type names ([f923f3e](https://github.com/softvasco/outbox-kit/commit/f923f3e082caedb1c8458a1ffc536ecd6ccd19b4))
* **outbox:** enqueue in the caller's ado.net transaction ([4bec739](https://github.com/softvasco/outbox-kit/commit/4bec739e71a7a9f5e40d37f6bffc861b0386e950))
* **outbox:** enqueue in the caller's ado.net transaction ([be4204c](https://github.com/softvasco/outbox-kit/commit/be4204ca5a445009be6e9ab9243aba9c89764739))
* **rabbitmq:** publish outbox messages with publisher confirms ([e435078](https://github.com/softvasco/outbox-kit/commit/e435078753d92ec842cf2095a22b7d6a6713ee9a))
* **rabbitmq:** rabbitmq transport with publisher confirms ([636d31a](https://github.com/softvasco/outbox-kit/commit/636d31a000c3a714f486cbf4b556424a4e65e992))
* **rabbitmq:** register the transport with AddRabbitMqTransport ([d45968e](https://github.com/softvasco/outbox-kit/commit/d45968eda74a764a37db5a280b659646df01e4e8))
* relay metrics for sends, failures, dead letters and backlog ([b16134b](https://github.com/softvasco/outbox-kit/commit/b16134b8ebc0ad0452fb5ddc52a25d977584b4b5))
* **retention:** clean up dispatched messages in the background ([91ebe18](https://github.com/softvasco/outbox-kit/commit/91ebe18e475fcc02a924e998bc9922af1fb564d2))
* **retention:** delete old dispatched messages ([cb73e6c](https://github.com/softvasco/outbox-kit/commit/cb73e6c33dfe44b553c78577385c2b28b91d40d7))
* **sample:** export outbox metrics and check the backlog ([c089628](https://github.com/softvasco/outbox-kit/commit/c089628c18ec2e8372add693deecc3216951d3db))
* **samples:** aspire apphost for the orders sample ([7f19b33](https://github.com/softvasco/outbox-kit/commit/7f19b33229e1f4ae74215ce6bcce4f0ff1cfe94b))
* **samples:** aspire sample with an api, postgresql, rabbitmq and a consumer ([5d9e7d1](https://github.com/softvasco/outbox-kit/commit/5d9e7d11982bccc0b66e84827dc31d9369a08fc5))
* **samples:** billing consumer that invoices each order once ([0fae9ae](https://github.com/softvasco/outbox-kit/commit/0fae9ae51b59d343ffe1719c4a2e8a26a4aac01c))
* **samples:** one trace from the order request to the invoice ([23e78e0](https://github.com/softvasco/outbox-kit/commit/23e78e064dfd630948a63fbca0f836be7be42685))
* **samples:** orders api that saves through the outbox ([e221923](https://github.com/softvasco/outbox-kit/commit/e22192327e95d2c6b77b8328f7d6b4a07dc392c0))
* **servicebus:** add an Azure Service Bus transport ([bad63ad](https://github.com/softvasco/outbox-kit/commit/bad63ad46c4659739917ecf434197ee8dfc36d2f))
* **servicebus:** add an Azure Service Bus transport ([9317a04](https://github.com/softvasco/outbox-kit/commit/9317a04cfc7dc835e4622bc14486ccffcd1b0398))
* **stores:** claim batches with skip locked and readpast ([19be3c2](https://github.com/softvasco/outbox-kit/commit/19be3c2e66d8250f741f367f683be9ef30ec600c))
* **stores:** claim only the oldest pending message per key ([1de308c](https://github.com/softvasco/outbox-kit/commit/1de308cc53365120fe2d5043dd47edd6692f4e21))
* **stores:** delete dispatched messages in batches ([5c2efe5](https://github.com/softvasco/outbox-kit/commit/5c2efe5db1101e484e7c2bbe827b0e12291a7ae7))
* **stores:** read the backlog, pending count and oldest message ([411152c](https://github.com/softvasco/outbox-kit/commit/411152c29f1dda8e9f921e455f94c772ebf3f366))
* **stores:** record failed sends and park dead letters ([892720c](https://github.com/softvasco/outbox-kit/commit/892720cb7f853111195970b184b79478f892ad09))
* **stores:** send messages for one ordering key in order ([3463b23](https://github.com/softvasco/outbox-kit/commit/3463b2376bec103d5097193547b47699af72b70b))
* **transports:** carry the traceparent header to the broker ([18caf60](https://github.com/softvasco/outbox-kit/commit/18caf60c1b761d49bef7e7833f292e8190f95cf1))
* **transports:** in-memory transport for tests and samples ([a29ada6](https://github.com/softvasco/outbox-kit/commit/a29ada63a64b957352f79202fdf56fbff8603dd7))
* **transports:** in-memory transport for tests and samples ([f23d443](https://github.com/softvasco/outbox-kit/commit/f23d4434f729cdf704d374db6122473c379f10b2))


### Bug Fixes

* **rabbitmq:** drop the channel after a publish times out ([5842ffa](https://github.com/softvasco/outbox-kit/commit/5842ffa1fbe53dc967d01837f9747f2e96253411))
* **rabbitmq:** keep retrying while the broker is frozen ([02aed81](https://github.com/softvasco/outbox-kit/commit/02aed8199b5e7d2ec46db477d022d55a270d4d0b))
* **rabbitmq:** keep the confirm timeout well under the claim ([e513f2d](https://github.com/softvasco/outbox-kit/commit/e513f2d2c3e0092df1d07cffafec2c6d51d5b724))


### Performance Improvements

* benchmark dispatch throughput per batch size ([3a5e571](https://github.com/softvasco/outbox-kit/commit/3a5e571ed4239ee0c48363c1fcf452be8bed4a18))
* benchmark dispatch throughput per batch size ([73b417c](https://github.com/softvasco/outbox-kit/commit/73b417cc1eb8cf64c158e9204de615b52a367f3b))

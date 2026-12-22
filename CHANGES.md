# Changelog

## [1.29.1](https://github.com/googleapis/go-sql-spanner/compare/v1.29.0...v1.29.1) (2026-12-22)


### Bug Fixes

* Update all dependencies ([#1000](https://github.com/googleapis/go-sql-spanner/issues/1000)) ([92e8dbb](https://github.com/googleapis/go-sql-spanner/commit/92e8dbbcef789cbf21d67013fb4843a4b584947a))
* Update all dependencies to 6871568 ([#1002](https://github.com/googleapis/go-sql-spanner/issues/1002)) ([a949171](https://github.com/googleapis/go-sql-spanner/commit/a949171f2055952623af5c7aeed87e49bf1496d5))
* Update dependency com.google.errorprone:error_prone_annotations to v2.54.0 ([#1001](https://github.com/googleapis/go-sql-spanner/issues/1001)) ([90e6ed7](https://github.com/googleapis/go-sql-spanner/commit/90e6ed7f4fd798c635e4945e5cd3552dad88dfa1))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.22.final ([#996](https://github.com/googleapis/go-sql-spanner/issues/996)) ([80e8984](https://github.com/googleapis/go-sql-spanner/commit/80e8984169e48cd54f43ea31f93e6c6c5215a0db))
* Update protobuf monorepo ([#1003](https://github.com/googleapis/go-sql-spanner/issues/1003)) ([3c1552d](https://github.com/googleapis/go-sql-spanner/commit/3c1552df1f4ba2c4aaf005b6dac2b256d81646da))

## [1.29.0](https://github.com/googleapis/go-sql-spanner/compare/v1.28.0...v1.29.0) (2026-12-11)


### Features

* Migrate last DDL operation ID to connection state ([#948](https://github.com/googleapis/go-sql-spanner/issues/948)) ([982126d](https://github.com/googleapis/go-sql-spanner/commit/982126d2af0b47c307a03d3f7670646945b9c227))
* Resolve database default_transaction_isolation at startup ([#953](https://github.com/googleapis/go-sql-spanner/issues/953)) ([a90a393](https://github.com/googleapis/go-sql-spanner/commit/a90a3933453f101ff62f5f7d9c1144fdf9f99fc8))
* Support savepoint SQL statement execution and in-error recovery ([#939](https://github.com/googleapis/go-sql-spanner/issues/939)) ([29ee290](https://github.com/googleapis/go-sql-spanner/commit/29ee2903fc99af5949fa4028319f61823e508fe0))


### Bug Fixes

* Avoid dropping buffered rows in partitioned queries ([#965](https://github.com/googleapis/go-sql-spanner/issues/965)) ([55d275e](https://github.com/googleapis/go-sql-spanner/commit/55d275e63c1271018dcc65027f45ba17bb1b1af2))
* Prevent disclosure and SQL mutation of sensitive connection properties ([#959](https://github.com/googleapis/go-sql-spanner/issues/959)) ([522ed02](https://github.com/googleapis/go-sql-spanner/commit/522ed02f6a862ced0b9faa6eb92c4b531595ed32))
* Propagate context errors and clean up transactions during retries ([#966](https://github.com/googleapis/go-sql-spanner/issues/966)) ([b3f7415](https://github.com/googleapis/go-sql-spanner/commit/b3f7415d14f4c41962c3b501a63b61685a9c1c9c))
* Reject RESET and SET DEFAULT/NULL for read-only connection properties ([#981](https://github.com/googleapis/go-sql-spanner/issues/981)) ([b613918](https://github.com/googleapis/go-sql-spanner/commit/b6139181c1b09e1360912a19a3588bd70ab1307d))
* Tell NULL, false and shifted array values apart in retry checksums ([#986](https://github.com/googleapis/go-sql-spanner/issues/986)) ([884f962](https://github.com/googleapis/go-sql-spanner/commit/884f962444a4d8a78358cc400212515df56b929f))
* Update all dependencies ([#931](https://github.com/googleapis/go-sql-spanner/issues/931)) ([07ec3e0](https://github.com/googleapis/go-sql-spanner/commit/07ec3e027729823a2c61fbbe401ac2368d6b4d60))
* Update all dependencies ([#942](https://github.com/googleapis/go-sql-spanner/issues/942)) ([f9bfef5](https://github.com/googleapis/go-sql-spanner/commit/f9bfef50c162ebd2f02275a44590f73cf1871c02))
* Update all dependencies ([#944](https://github.com/googleapis/go-sql-spanner/issues/944)) ([fdd78c3](https://github.com/googleapis/go-sql-spanner/commit/fdd78c39330c75a681ac306735294da84c484737))
* Update all dependencies ([#964](https://github.com/googleapis/go-sql-spanner/issues/964)) ([a9e3106](https://github.com/googleapis/go-sql-spanner/commit/a9e3106773c37a23261380baff8894a492adefbb))
* Update all dependencies ([#967](https://github.com/googleapis/go-sql-spanner/issues/967)) ([b321b21](https://github.com/googleapis/go-sql-spanner/commit/b321b219af20738ce67bb48859123b2b2b0e6f5e))
* Update all dependencies ([#975](https://github.com/googleapis/go-sql-spanner/issues/975)) ([8afcfa6](https://github.com/googleapis/go-sql-spanner/commit/8afcfa6e62529acee9ba7c6d5ab783af52f227dc))
* Update all dependencies ([#982](https://github.com/googleapis/go-sql-spanner/issues/982)) ([55b963a](https://github.com/googleapis/go-sql-spanner/commit/55b963a659b491d5944d2a65f1b0f1632418f388))
* Update all dependencies ([#985](https://github.com/googleapis/go-sql-spanner/issues/985)) ([fd1ec5b](https://github.com/googleapis/go-sql-spanner/commit/fd1ec5b980354253ca364380c84bc71e60034668))
* Update all dependencies ([#989](https://github.com/googleapis/go-sql-spanner/issues/989)) ([df5063f](https://github.com/googleapis/go-sql-spanner/commit/df5063f72676d4d156152532bdf8db190f4bf2b5))
* Update all dependencies ([#991](https://github.com/googleapis/go-sql-spanner/issues/991)) ([6432a92](https://github.com/googleapis/go-sql-spanner/commit/6432a92887264dde3e94f880e5a05aa27c0c30f5))
* Update dependency com.google.errorprone:error_prone_annotations to v2.52.0 ([#940](https://github.com/googleapis/go-sql-spanner/issues/940)) ([bb19d9a](https://github.com/googleapis/go-sql-spanner/commit/bb19d9ae6e9ca2dcb08c98e8dbe729a0c726af6e))
* Update dependency com.google.errorprone:error_prone_annotations to v2.53.0 ([#968](https://github.com/googleapis/go-sql-spanner/issues/968)) ([1303ed0](https://github.com/googleapis/go-sql-spanner/commit/1303ed05a2bfb5c0089b9a7a8ef0c4a0f6a59614))
* Update dependency io.grpc:grpc-bom to v1.86.0 ([#976](https://github.com/googleapis/go-sql-spanner/issues/976)) ([214452b](https://github.com/googleapis/go-sql-spanner/commit/214452b119254f54924e3c9c6ff3d3247fa9aaf1))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.20.final ([#937](https://github.com/googleapis/go-sql-spanner/issues/937)) ([12db54e](https://github.com/googleapis/go-sql-spanner/commit/12db54e3ace381bdecca715fb653040a40115721))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.21.final ([#963](https://github.com/googleapis/go-sql-spanner/issues/963)) ([745ece4](https://github.com/googleapis/go-sql-spanner/commit/745ece4d7255e11da6d1a63e892a9de2db24d9ed))
* Update module cloud.google.com/go/longrunning to v1.5.0 ([#941](https://github.com/googleapis/go-sql-spanner/issues/941)) ([de4711d](https://github.com/googleapis/go-sql-spanner/commit/de4711d3c16c4e9c9fad433e6ea6a2db6201da4e))
* Update module cloud.google.com/go/spanner to v1.96.2 ([#972](https://github.com/googleapis/go-sql-spanner/issues/972)) ([a789cdf](https://github.com/googleapis/go-sql-spanner/commit/a789cdf727e4702b9d6a17c057f11a37f6a9abe0))
* Update module github.com/testcontainers/testcontainers-go to v0.45.0 ([#945](https://github.com/googleapis/go-sql-spanner/issues/945)) ([46d095f](https://github.com/googleapis/go-sql-spanner/commit/46d095faf0b84015f423dc759b1ef0bd1c26b137))
* Validate credential types in connection properties ([#955](https://github.com/googleapis/go-sql-spanner/issues/955)) ([359d1f8](https://github.com/googleapis/go-sql-spanner/commit/359d1f8012161e0eefd75849a0db5671f3f07b56))

## [1.28.0](https://github.com/googleapis/go-sql-spanner/compare/v1.27.0...v1.28.0) (2026-10-28)


### Features

* Add driver support for Spanner Omni connection options ([#927](https://github.com/googleapis/go-sql-spanner/issues/927)) ([09e8564](https://github.com/googleapis/go-sql-spanner/commit/09e8564ce885825187cef9e9c57b6eed7ceaa34d))
* Add support for parsing savepoint statements ([#922](https://github.com/googleapis/go-sql-spanner/issues/922)) ([7ae7869](https://github.com/googleapis/go-sql-spanner/commit/7ae786988ee040ea8c0945191b335b10a647b52d))


### Bug Fixes

* Update all dependencies ([#919](https://github.com/googleapis/go-sql-spanner/issues/919)) ([f020b2a](https://github.com/googleapis/go-sql-spanner/commit/f020b2a422c77e91b4c23302e77830d816a97911))
* Update dependency com.google.errorprone:error_prone_annotations to v2.51.0 ([#921](https://github.com/googleapis/go-sql-spanner/issues/921)) ([2d12eda](https://github.com/googleapis/go-sql-spanner/commit/2d12eda19806d251726ff50470b7ab20d6aac1c3))
* Update dependency io.grpc:grpc-bom to v1.84.3 ([#916](https://github.com/googleapis/go-sql-spanner/issues/916)) ([cd72bcb](https://github.com/googleapis/go-sql-spanner/commit/cd72bcb0df615e1052920605f85f738f80129d73))
* Update dependency io.grpc:grpc-bom to v1.85.1 ([#920](https://github.com/googleapis/go-sql-spanner/issues/920)) ([290d0cd](https://github.com/googleapis/go-sql-spanner/commit/290d0cd7d75d02a15beb48008f02700d9bda066c))

## [1.27.0](https://github.com/googleapis/go-sql-spanner/compare/v1.26.0...v1.27.0) (2026-10-13)


### Features

* Enrich error with SQLSTATE for PG database ([#878](https://github.com/googleapis/go-sql-spanner/issues/878)) ([1259f94](https://github.com/googleapis/go-sql-spanner/commit/1259f946498d11a45c3e6551650e4dab509a910b))
* Implement PG transaction state ([#890](https://github.com/googleapis/go-sql-spanner/issues/890)) ([e9a4a4e](https://github.com/googleapis/go-sql-spanner/commit/e9a4a4e9715ee8a0929164c47bde6f82dae5a4e7))
* Support parsing 't'/'f' representation for bool types ([#871](https://github.com/googleapis/go-sql-spanner/issues/871)) ([b15ed5e](https://github.com/googleapis/go-sql-spanner/commit/b15ed5e5c9b710a5bab0ac560614a70ec6f3934e))
* Support PG array type parsing ([#876](https://github.com/googleapis/go-sql-spanner/issues/876)) ([4ae6488](https://github.com/googleapis/go-sql-spanner/commit/4ae648862eb7b7752bc185e5b2d3a513be13b903))
* Support PG connection properties in driver ([#886](https://github.com/googleapis/go-sql-spanner/issues/886)) ([f6cec64](https://github.com/googleapis/go-sql-spanner/commit/f6cec64db3582634b6261c8da40533d2d990d50e))
* Support PostgreSQL connection strings (postgresql://) in driver ([#877](https://github.com/googleapis/go-sql-spanner/issues/877)) ([6d79c60](https://github.com/googleapis/go-sql-spanner/commit/6d79c60b9a794cfd84b466ec86a7db4f40360959))


### Bug Fixes

* **spannerlib:** Gracefully handle missing stats for single statements ([#887](https://github.com/googleapis/go-sql-spanner/issues/887)) ([d5ece8c](https://github.com/googleapis/go-sql-spanner/commit/d5ece8c76bc71de5a8c1dfba32814d9b01d9817b))
* **spannerlib:** Prevent connection leaks and hangs in FFI execution ([#866](https://github.com/googleapis/go-sql-spanner/issues/866)) ([436a013](https://github.com/googleapis/go-sql-spanner/commit/436a01385841f9ffb34362098c818b103af9989b))
* Update all dependencies ([#863](https://github.com/googleapis/go-sql-spanner/issues/863)) ([8f32bba](https://github.com/googleapis/go-sql-spanner/commit/8f32bba150ea01ca2b9e216e23a105b2d8126a20))
* Update all dependencies ([#868](https://github.com/googleapis/go-sql-spanner/issues/868)) ([b157fa8](https://github.com/googleapis/go-sql-spanner/commit/b157fa854f37a308d670e0aa7f7a1bb1cf085fb7))
* Update all dependencies ([#883](https://github.com/googleapis/go-sql-spanner/issues/883)) ([ad6f26e](https://github.com/googleapis/go-sql-spanner/commit/ad6f26e126e102b34d7503675f74287f93799a8a))
* Update all dependencies ([#884](https://github.com/googleapis/go-sql-spanner/issues/884)) ([fad5d8c](https://github.com/googleapis/go-sql-spanner/commit/fad5d8c32dd4f14a2ec16d867efb41582386a0db))
* Update all dependencies to f5fc221 ([#880](https://github.com/googleapis/go-sql-spanner/issues/880)) ([8a2328b](https://github.com/googleapis/go-sql-spanner/commit/8a2328b7666d2f604719b2e28ccf021fc95ae937))
* Update dependency io.grpc:grpc-bom to v1.82.2 ([#874](https://github.com/googleapis/go-sql-spanner/issues/874)) ([692d938](https://github.com/googleapis/go-sql-spanner/commit/692d938cb03a120af820cf5e2ec8d60322ca30eb))
* Update dependency io.grpc:grpc-bom to v1.84.2 ([#885](https://github.com/googleapis/go-sql-spanner/issues/885)) ([f5c9ef9](https://github.com/googleapis/go-sql-spanner/commit/f5c9ef9f9ea2ce38d0c908330f6f7b67a1fb4746))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.16.final ([#867](https://github.com/googleapis/go-sql-spanner/issues/867)) ([812b565](https://github.com/googleapis/go-sql-spanner/commit/812b5651a6fa4cc7f2a4d74046a6c7fe765fb46d))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.17.final ([#889](https://github.com/googleapis/go-sql-spanner/issues/889)) ([caadf1f](https://github.com/googleapis/go-sql-spanner/commit/caadf1f9c2abd602bcbe0fc2c85e7bcdd771df08))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.19.final ([#904](https://github.com/googleapis/go-sql-spanner/issues/904)) ([37e9c36](https://github.com/googleapis/go-sql-spanner/commit/37e9c3693e7b5b0c03465f946161bea8719a79e1))
* Update module cloud.google.com/go/longrunning to v1.2.0 ([#870](https://github.com/googleapis/go-sql-spanner/issues/870)) ([21fa783](https://github.com/googleapis/go-sql-spanner/commit/21fa78329df61772b388e3c363ac975894e704e1))
* Update module github.com/googleapis/go-sql-spanner to v1.26.0 ([#861](https://github.com/googleapis/go-sql-spanner/issues/861)) ([26b82b5](https://github.com/googleapis/go-sql-spanner/commit/26b82b52aeb37b2e5b9e0b16a218f19d4d305655))
* Update module github.com/testcontainers/testcontainers-go to v0.44.0 ([#892](https://github.com/googleapis/go-sql-spanner/issues/892)) ([e407756](https://github.com/googleapis/go-sql-spanner/commit/e4077560bda117f44b7b63a7d88f196d5ccee770))
* Update module google.golang.org/api to v0.288.0 ([#875](https://github.com/googleapis/go-sql-spanner/issues/875)) ([bcf5738](https://github.com/googleapis/go-sql-spanner/commit/bcf573885cf73eb66cdff95896177a76f02ae829))
* Update protobuf monorepo ([#901](https://github.com/googleapis/go-sql-spanner/issues/901)) ([2be3761](https://github.com/googleapis/go-sql-spanner/commit/2be3761d43d806cb68715b11dfb7ec9e9d9cec0a))

## [1.26.0](https://github.com/googleapis/go-sql-spanner/compare/v1.25.2...v1.26.0) (2026-06-29)


### Features

* Add directed_read connection variable ([#821](https://github.com/googleapis/go-sql-spanner/issues/821)) ([e8b6af3](https://github.com/googleapis/go-sql-spanner/commit/e8b6af390d057a2815be2b695bd1371ced65d531))
* Automatically set a default_sequence_kind on DDL failure ([#824](https://github.com/googleapis/go-sql-spanner/issues/824)) ([1bc1d6d](https://github.com/googleapis/go-sql-spanner/commit/1bc1d6dff1a2c469227af8db254888ca580ee2a5))
* Retrieve read timestamp from read-only transaction ([#834](https://github.com/googleapis/go-sql-spanner/issues/834)) ([3ba6ab1](https://github.com/googleapis/go-sql-spanner/commit/3ba6ab107b053ec2938dc00f7f878e433dd2c012))
* Support case-insensitive query parameter matching ([#823](https://github.com/googleapis/go-sql-spanner/issues/823)) ([d0368f6](https://github.com/googleapis/go-sql-spanner/commit/d0368f6c6330c3e241347a9f70f67186477f23a4))
* Support SHOW TRANSACTION variables and transaction_isolation alias ([#822](https://github.com/googleapis/go-sql-spanner/issues/822)) ([464bef4](https://github.com/googleapis/go-sql-spanner/commit/464bef4e39e528011e0e53a52759993ce3a72d22))


### Bug Fixes

* **conn:** Clone QueryOptions before modifying LastStatement field ([#820](https://github.com/googleapis/go-sql-spanner/issues/820)) ([6eb8e2b](https://github.com/googleapis/go-sql-spanner/commit/6eb8e2b91afd2955060fa756187e6af3c8b6a1f7))
* **examples:** Wait for emulator port to open before executing samples ([#828](https://github.com/googleapis/go-sql-spanner/issues/828)) ([f6fec0d](https://github.com/googleapis/go-sql-spanner/commit/f6fec0d6a15ad3b597e07aaaa62189230dc19580))
* **ruby-wrapper:** Resolve flakiness on Windows and path warning ([#829](https://github.com/googleapis/go-sql-spanner/issues/829)) ([87617cf](https://github.com/googleapis/go-sql-spanner/commit/87617cfd6a1cda1b4ffd45ed0bd91a91665e8f11))
* Support read-only transactions in RunTransaction ([#826](https://github.com/googleapis/go-sql-spanner/issues/826)) ([1c33428](https://github.com/googleapis/go-sql-spanner/commit/1c33428759ef3de07d6915660e4b8fa86155da47))
* **test:** Resolve flakiness in MaxIdleConnections tests ([#825](https://github.com/googleapis/go-sql-spanner/issues/825)) ([fd7de25](https://github.com/googleapis/go-sql-spanner/commit/fd7de259a4b403be1c79d4bbb1208a6dd97ddb07))
* **test:** Resolve flakiness in TestStatementTimeout by adding delay to ExecuteSql ([#827](https://github.com/googleapis/go-sql-spanner/issues/827)) ([318e4b4](https://github.com/googleapis/go-sql-spanner/commit/318e4b40818df20932d462c99aeb2dae91cfe834))
* Update all dependencies ([#851](https://github.com/googleapis/go-sql-spanner/issues/851)) ([f925772](https://github.com/googleapis/go-sql-spanner/commit/f925772e92b172f83be3df745aecf24c65f28d6d))
* Update dependency io.grpc:grpc-bom to v1.82.1 ([#853](https://github.com/googleapis/go-sql-spanner/issues/853)) ([107a767](https://github.com/googleapis/go-sql-spanner/commit/107a767d64f9652ca99eb8196cc209df20d1480d))
* Update module cloud.google.com/go/longrunning to v1.1.0 ([#859](https://github.com/googleapis/go-sql-spanner/issues/859)) ([e8e22d6](https://github.com/googleapis/go-sql-spanner/commit/e8e22d65af20716b0ce9bebd270ffd62ebf3f4b1))

## [1.25.2](https://github.com/googleapis/go-sql-spanner/compare/v1.25.1...v1.25.2) (2026-06-22)


### Bug Fixes

* **test:** Resolve flakiness in TestTransactionTimeout by using larger timeouts ([#831](https://github.com/googleapis/go-sql-spanner/issues/831)) ([43f16ae](https://github.com/googleapis/go-sql-spanner/commit/43f16ae200743a8686a17ad332a945dacbb8b206))
* Update all dependencies ([#802](https://github.com/googleapis/go-sql-spanner/issues/802)) ([ab3085e](https://github.com/googleapis/go-sql-spanner/commit/ab3085eb6d984d05a4b17286c331802656c7a864))
* Update all dependencies ([#836](https://github.com/googleapis/go-sql-spanner/issues/836)) ([964741b](https://github.com/googleapis/go-sql-spanner/commit/964741b0db007055bea52dbcfcef75c144f53666))
* Update all dependencies (major) ([#707](https://github.com/googleapis/go-sql-spanner/issues/707)) ([7b13486](https://github.com/googleapis/go-sql-spanner/commit/7b134860e28986e9e954a8185ec7948e4ec1cfed))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.15.final [security] ([#805](https://github.com/googleapis/go-sql-spanner/issues/805)) ([ce283be](https://github.com/googleapis/go-sql-spanner/commit/ce283be247570169e52bb1ab4b3fc510765582f5))
* Update error-prone monorepo to v2.50.0 ([#839](https://github.com/googleapis/go-sql-spanner/issues/839)) ([a513fe3](https://github.com/googleapis/go-sql-spanner/commit/a513fe3aa7eaa80f0da0d01916ec4fc275e7a571))
* Update grpc-java monorepo to v1.81.0 ([#803](https://github.com/googleapis/go-sql-spanner/issues/803)) ([3148e31](https://github.com/googleapis/go-sql-spanner/commit/3148e3146efdb41ea4a6aba463420a4eafac20df))
* Update grpc-java monorepo to v1.82.0 ([#842](https://github.com/googleapis/go-sql-spanner/issues/842)) ([50466b7](https://github.com/googleapis/go-sql-spanner/commit/50466b7ff3755eae64ea3f33ec9d93bc23a37336))
* Update jna monorepo to v5.19.0 ([#810](https://github.com/googleapis/go-sql-spanner/issues/810)) ([45150aa](https://github.com/googleapis/go-sql-spanner/commit/45150aaffc14476922994e6d2e568dd2aa6306c6))
* Update jna monorepo to v5.19.1 ([#841](https://github.com/googleapis/go-sql-spanner/issues/841)) ([da2fd04](https://github.com/googleapis/go-sql-spanner/commit/da2fd046347d0d44ec6a925e5f3dcd15b6fccd8c))
* Update protobuf monorepo ([#843](https://github.com/googleapis/go-sql-spanner/issues/843)) ([ad85b3f](https://github.com/googleapis/go-sql-spanner/commit/ad85b3fe766207b17b6b0f243fc3062dc23292f7))
* Update protobuf monorepo to v4.35.0 ([#808](https://github.com/googleapis/go-sql-spanner/issues/808)) ([b1a6b25](https://github.com/googleapis/go-sql-spanner/commit/b1a6b25023ac4abf12c8adda72fb9467f4db823d))
* Update testcontainers-go monorepo to v0.43.0 ([#849](https://github.com/googleapis/go-sql-spanner/issues/849)) ([985b04c](https://github.com/googleapis/go-sql-spanner/commit/985b04c5208aec36de578b104241ffb7740e470f))

## [1.25.1](https://github.com/googleapis/go-sql-spanner/compare/v1.25.0...v1.25.1) (2026-04-29)


### Bug Fixes

* Update all dependencies ([#797](https://github.com/googleapis/go-sql-spanner/issues/797)) ([cc7c94b](https://github.com/googleapis/go-sql-spanner/commit/cc7c94bea784fece326b3aecaa6a1c7fbce93953))


### Performance Improvements

* Decode values directly from row ([#795](https://github.com/googleapis/go-sql-spanner/issues/795)) ([ed619ad](https://github.com/googleapis/go-sql-spanner/commit/ed619ad7ac2e2a189e466f801febf64b68651af9))

## [1.25.0](https://github.com/googleapis/go-sql-spanner/compare/v1.24.1...v1.25.0) (2026-04-14)


### Features

* Add database_dialect property ([#794](https://github.com/googleapis/go-sql-spanner/issues/794)) ([acb1f42](https://github.com/googleapis/go-sql-spanner/commit/acb1f42d395ffad75e96d3f89befd6214b2f9fcd))


### Bug Fixes

* **spannerdriver:** Populate QueryStats in ResultSetStats ([#778](https://github.com/googleapis/go-sql-spanner/issues/778)) ([7e8b1fe](https://github.com/googleapis/go-sql-spanner/commit/7e8b1fe9087609bffc24cbbb7230b05b477a9e91))
* Update all dependencies ([#765](https://github.com/googleapis/go-sql-spanner/issues/765)) ([2016a5c](https://github.com/googleapis/go-sql-spanner/commit/2016a5ce79f9c8ed1e6dcf699c17576497ee3da5))
* Update dependency com.google.errorprone:error_prone_annotations to v2.49.0 ([#791](https://github.com/googleapis/go-sql-spanner/issues/791)) ([e2a80fa](https://github.com/googleapis/go-sql-spanner/commit/e2a80fa7515f45c339bfbd69caae2e6edd7c6c29))
* Update dependency io.grpc:grpc-bom to v1.80.0 ([#767](https://github.com/googleapis/go-sql-spanner/issues/767)) ([8d1d635](https://github.com/googleapis/go-sql-spanner/commit/8d1d6355d103e3e07b481756f5e2226de7cf0180))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.12.final ([#775](https://github.com/googleapis/go-sql-spanner/issues/775)) ([f81fc98](https://github.com/googleapis/go-sql-spanner/commit/f81fc9800a4c1dca9402c769fd16db362ead9bde))
* Update module github.com/testcontainers/testcontainers-go to v0.42.0 ([#768](https://github.com/googleapis/go-sql-spanner/issues/768)) ([338cf58](https://github.com/googleapis/go-sql-spanner/commit/338cf587382fdeef2421dcf3ee1b2e1e59562cd0))
* Update protobuf monorepo ([#774](https://github.com/googleapis/go-sql-spanner/issues/774)) ([faab4ee](https://github.com/googleapis/go-sql-spanner/commit/faab4ee147c3279bcf0053ea5f382a3caec2a93f))

## [1.24.1](https://github.com/googleapis/go-sql-spanner/compare/v1.24.0...v1.24.1) (2026-03-06)


### Bug Fixes

* Update all dependencies ([#750](https://github.com/googleapis/go-sql-spanner/issues/750)) ([107c133](https://github.com/googleapis/go-sql-spanner/commit/107c1331cf1f3d61c7ad6c533e18fdc8566e8771))
* Update dependency com.google.errorprone:error_prone_annotations to v2.48.0 ([#757](https://github.com/googleapis/go-sql-spanner/issues/757)) ([fe99422](https://github.com/googleapis/go-sql-spanner/commit/fe99422f2a4a0edd2100a571f60ffb7c830273b0))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.10.final ([#702](https://github.com/googleapis/go-sql-spanner/issues/702)) ([a078428](https://github.com/googleapis/go-sql-spanner/commit/a07842819492f8f95f2377524dcc765ad0f2b556))
* Update protobuf monorepo ([#755](https://github.com/googleapis/go-sql-spanner/issues/755)) ([666615c](https://github.com/googleapis/go-sql-spanner/commit/666615c7fede6f2b37dc1196706c4201f4f63d14))

## [1.24.0](https://github.com/googleapis/go-sql-spanner/compare/v1.23.0...v1.24.0) (2026-02-13)


### Features

* Introduce asynchronous DDL execution modes ([#729](https://github.com/googleapis/go-sql-spanner/issues/729)) ([13253b4](https://github.com/googleapis/go-sql-spanner/commit/13253b422508c10318a3dee2e35a3a64194d0b83))
* Support partitioned queries through SQL statements ([#714](https://github.com/googleapis/go-sql-spanner/issues/714)) ([db0a239](https://github.com/googleapis/go-sql-spanner/commit/db0a239e6f5296122893672f4938e531b802dea6))


### Bug Fixes

* Translate named parameters for PostgreSQL ([#749](https://github.com/googleapis/go-sql-spanner/issues/749)) ([32c334d](https://github.com/googleapis/go-sql-spanner/commit/32c334df943bb87584f51a775a10cca530c3c4f5)), refs [#738](https://github.com/googleapis/go-sql-spanner/issues/738) [#601](https://github.com/googleapis/go-sql-spanner/issues/601) [#730](https://github.com/googleapis/go-sql-spanner/issues/730)
* Update all dependencies ([#741](https://github.com/googleapis/go-sql-spanner/issues/741)) ([3dd5a9c](https://github.com/googleapis/go-sql-spanner/commit/3dd5a9cc5404eab407d899649a69e29d9b37e4be))
* Update all dependencies ([#748](https://github.com/googleapis/go-sql-spanner/issues/748)) ([12785b2](https://github.com/googleapis/go-sql-spanner/commit/12785b2f2915751ac5604c29592b9fdbf6fad300))
* Update dependency io.grpc:grpc-bom to v1.79.0 ([#745](https://github.com/googleapis/go-sql-spanner/issues/745)) ([258759f](https://github.com/googleapis/go-sql-spanner/commit/258759fbaf590e451f38f2e2a3d9088c20553a60))
* Update protobuf monorepo ([#743](https://github.com/googleapis/go-sql-spanner/issues/743)) ([a28cf8a](https://github.com/googleapis/go-sql-spanner/commit/a28cf8a26d7fd788d67a7d53db4540afcd5104d9))


### Performance Improvements

* Remove session pool ([#751](https://github.com/googleapis/go-sql-spanner/issues/751)) ([4ea9f31](https://github.com/googleapis/go-sql-spanner/commit/4ea9f31a5321ad20c16895b4aa2bc89b333ed4e3))

## [1.23.0](https://github.com/googleapis/go-sql-spanner/compare/v1.22.0...v1.23.0) (2026-01-26)


### Features

* Add dialect connection property ([#710](https://github.com/googleapis/go-sql-spanner/issues/710)) ([2e92beb](https://github.com/googleapis/go-sql-spanner/commit/2e92beb2d10be9e2e199206a440eaf4e79f700b4))
* Add driver support for experimental host ([#724](https://github.com/googleapis/go-sql-spanner/issues/724)) ([36908a2](https://github.com/googleapis/go-sql-spanner/commit/36908a25d60721547c96e3d28548e210a8dc9a13))
* Add option to decode NUMERIC to string ([#717](https://github.com/googleapis/go-sql-spanner/issues/717)) ([a2fdf7b](https://github.com/googleapis/go-sql-spanner/commit/a2fdf7b48890f5e88d72fb5779383e7161356f7c))
* Send string params as untyped values to Spanner ([#720](https://github.com/googleapis/go-sql-spanner/issues/720)) ([4de7250](https://github.com/googleapis/go-sql-spanner/commit/4de7250a740bd1a6f781a0f6be5b670975508076))
* Support Prepare for client-side statements ([#726](https://github.com/googleapis/go-sql-spanner/issues/726)) ([3a2917f](https://github.com/googleapis/go-sql-spanner/commit/3a2917f7b66332862e40568ebb50b09f24dee5d4))


### Bug Fixes

* Correctly decode specific PG JSONB and NUMERIC types ([#725](https://github.com/googleapis/go-sql-spanner/issues/725)) ([032afab](https://github.com/googleapis/go-sql-spanner/commit/032afab4683eddb7f587f355b4daf09f918b607a))
* DecodeToNativeArrays in ConnectorConfig was ignored ([#734](https://github.com/googleapis/go-sql-spanner/issues/734)) ([97a84c7](https://github.com/googleapis/go-sql-spanner/commit/97a84c7d700b2909d44111b66a6e10b052db2660)), refs [#731](https://github.com/googleapis/go-sql-spanner/issues/731)
* Only close the connector once the usage count reaches zero ([#718](https://github.com/googleapis/go-sql-spanner/issues/718)) ([60cc893](https://github.com/googleapis/go-sql-spanner/commit/60cc89343d12d252656f65feabd7b87386c9bd1f))
* Update all dependencies ([#703](https://github.com/googleapis/go-sql-spanner/issues/703)) ([8960e64](https://github.com/googleapis/go-sql-spanner/commit/8960e64242b31fe04f923029e9c76156f1b1b5c5))
* Update protobuf monorepo ([#721](https://github.com/googleapis/go-sql-spanner/issues/721)) ([a79356f](https://github.com/googleapis/go-sql-spanner/commit/a79356f9587bac364065058b997c53b3cc60a8d4))
* Update protobuf monorepo ([#723](https://github.com/googleapis/go-sql-spanner/issues/723)) ([3f48e14](https://github.com/googleapis/go-sql-spanner/commit/3f48e144a7212e0a8a5d6dc38f5e66d53c841020))

## [1.22.0](https://github.com/googleapis/go-sql-spanner/compare/v1.21.0...v1.22.0) (2025-12-15)


### Features

* Add Split function to parser ([#634](https://github.com/googleapis/go-sql-spanner/issues/634)) ([302e860](https://github.com/googleapis/go-sql-spanner/commit/302e860f6858f24bf044a6d42b6a96f9c38706d5))
* Add support for multi-sql using next_result_set ([#676](https://github.com/googleapis/go-sql-spanner/issues/676)) ([8d068d1](https://github.com/googleapis/go-sql-spanner/commit/8d068d10865bd806548eff4a78fca2f8ae4d2845))
* Add support for statement-scoped connection state ([#599](https://github.com/googleapis/go-sql-spanner/issues/599)) ([5a158c3](https://github.com/googleapis/go-sql-spanner/commit/5a158c3c650103718fcd496dc06868ec04339e1e))
* Add TimestampBound option to ExecOptions ([#522](https://github.com/googleapis/go-sql-spanner/issues/522)) ([fc78709](https://github.com/googleapis/go-sql-spanner/commit/fc78709445a6867138dc3b2bbddf06397640acbc))
* Support CREATE DATABASE with extra statements ([#629](https://github.com/googleapis/go-sql-spanner/issues/629)) ([e09de0b](https://github.com/googleapis/go-sql-spanner/commit/e09de0ba83f878ded761e82d5b0403745a4c3c66))
* Support multi-statement SQL strings in QueryContext ([#638](https://github.com/googleapis/go-sql-spanner/issues/638)) ([019442f](https://github.com/googleapis/go-sql-spanner/commit/019442f334ad44b04cc29734934c8dc42632a8fa))
* Support statement_timeout and transaction_timeout property ([#578](https://github.com/googleapis/go-sql-spanner/issues/578)) ([b542646](https://github.com/googleapis/go-sql-spanner/commit/b542646528eeff4a11e27b8c4232492392d97aed))


### Bug Fixes

* Backslash at end of string was misinterpreted ([#651](https://github.com/googleapis/go-sql-spanner/issues/651)) ([fc2fdd5](https://github.com/googleapis/go-sql-spanner/commit/fc2fdd53b913d9626f9f843bb533d903069de561))
* Close iterator on error ([#644](https://github.com/googleapis/go-sql-spanner/issues/644)) ([c0023ee](https://github.com/googleapis/go-sql-spanner/commit/c0023eebdbd45b566b431bf16e325ba0de98c7cd))
* Dollar-quote tags may not contain whitespaces ([#606](https://github.com/googleapis/go-sql-spanner/issues/606)) ([db609ec](https://github.com/googleapis/go-sql-spanner/commit/db609ec8dc1d8427dfd1f76fd1bc85ca782be034))
* Support e-strings for PostgreSQL ([#607](https://github.com/googleapis/go-sql-spanner/issues/607)) ([d050b1c](https://github.com/googleapis/go-sql-spanner/commit/d050b1c37f021b6eb94ff9112d104674360b14a8))
* Update all dependencies ([#588](https://github.com/googleapis/go-sql-spanner/issues/588)) ([2e97f4c](https://github.com/googleapis/go-sql-spanner/commit/2e97f4c8aaeca2deec5fb669f3b47644e9eac4d8))
* Update all dependencies ([#639](https://github.com/googleapis/go-sql-spanner/issues/639)) ([2311ffb](https://github.com/googleapis/go-sql-spanner/commit/2311ffbd367afc089c14955c3331f18236454a1e))
* Update all dependencies ([#646](https://github.com/googleapis/go-sql-spanner/issues/646)) ([b9dfc57](https://github.com/googleapis/go-sql-spanner/commit/b9dfc57ea35af5e9ce44e0a34dcfff31c9469a93))
* Update all dependencies ([#692](https://github.com/googleapis/go-sql-spanner/issues/692)) ([af69259](https://github.com/googleapis/go-sql-spanner/commit/af6925933d06510ae1c2c1b47f3dbdc655559e74))
* Update dependency io.grpc:grpc-bom to v1.77.0 ([#640](https://github.com/googleapis/go-sql-spanner/issues/640)) ([a7cab7e](https://github.com/googleapis/go-sql-spanner/commit/a7cab7e656b35a3271142a69b00b1af482d5b157))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.8.final ([#694](https://github.com/googleapis/go-sql-spanner/issues/694)) ([4ab3748](https://github.com/googleapis/go-sql-spanner/commit/4ab374854b5faeba8184dfe27004c0541923febd))
* Update module github.com/testcontainers/testcontainers-go to v0.40.0 ([#602](https://github.com/googleapis/go-sql-spanner/issues/602)) ([822b5a4](https://github.com/googleapis/go-sql-spanner/commit/822b5a4286e78e82b7e7de6de0237b231636851c))
* Update protobuf monorepo ([#633](https://github.com/googleapis/go-sql-spanner/issues/633)) ([21cbfa9](https://github.com/googleapis/go-sql-spanner/commit/21cbfa9ae79a54dacaff9ee06390d2ac3138c6fc))
* Update protobuf monorepo ([#671](https://github.com/googleapis/go-sql-spanner/issues/671)) ([d8fba2d](https://github.com/googleapis/go-sql-spanner/commit/d8fba2dc1379b7ab1d211686b89f9fb9e3215029))


### Performance Improvements

* Improve checksum calculation ([#688](https://github.com/googleapis/go-sql-spanner/issues/688)) ([6fb5cc8](https://github.com/googleapis/go-sql-spanner/commit/6fb5cc8f03b9d7d5c096fc725e101676b887c613))


### Documentation

* Update spannerlib-python documentation ([#685](https://github.com/googleapis/go-sql-spanner/issues/685)) ([30e6339](https://github.com/googleapis/go-sql-spanner/commit/30e6339ecd3236a5642ce1070348232c2c3f1ff8))
* Update spannerlmockserver documentation ([#684](https://github.com/googleapis/go-sql-spanner/issues/684)) ([22aa6eb](https://github.com/googleapis/go-sql-spanner/commit/22aa6eb5d42ba0fa01c63c4ede66e6c0a89e9467))

## [1.21.0](https://github.com/googleapis/go-sql-spanner/compare/v1.20.0...v1.21.0) (2025-10-29)


### Features

* Support connect_timeout property ([#577](https://github.com/googleapis/go-sql-spanner/issues/577)) ([6f87624](https://github.com/googleapis/go-sql-spanner/commit/6f87624c06e79401e3916d485b3d74ecc0c6bc05)), refs [#576](https://github.com/googleapis/go-sql-spanner/issues/576)


### Bug Fixes

* Remove git submodule from project ([#586](https://github.com/googleapis/go-sql-spanner/issues/586)) ([bb26650](https://github.com/googleapis/go-sql-spanner/commit/bb26650539dda6e744f7db13eb197b55fec1a2da))
* Update all dependencies ([#584](https://github.com/googleapis/go-sql-spanner/issues/584)) ([19ce82c](https://github.com/googleapis/go-sql-spanner/commit/19ce82c583fccf425d0dff5b3202b82a7d81d8f1))

## [1.20.0](https://github.com/googleapis/go-sql-spanner/compare/v1.19.0...v1.20.0) (2025-10-28)


### Features

* Parse SET TRANSACTION statements ([#549](https://github.com/googleapis/go-sql-spanner/issues/549)) ([6a396d3](https://github.com/googleapis/go-sql-spanner/commit/6a396d35be5b7ccbc5bb0e1cae5ad503ed705e5e))
* Support transaction options in BEGIN statements ([#550](https://github.com/googleapis/go-sql-spanner/issues/550)) ([49e945e](https://github.com/googleapis/go-sql-spanner/commit/49e945e9a22be07f88168e80cdc842b23daa5a67))


### Bug Fixes

* Return batch update counts also when retries are disabled ([#566](https://github.com/googleapis/go-sql-spanner/issues/566)) ([6f8c1e2](https://github.com/googleapis/go-sql-spanner/commit/6f8c1e2546459ae930ed6faae4127da6c25ceeef))
* Update all dependencies ([#551](https://github.com/googleapis/go-sql-spanner/issues/551)) ([7457422](https://github.com/googleapis/go-sql-spanner/commit/7457422807a9b2ed83cacc13f251c5826d64165f))
* Update all dependencies ([#556](https://github.com/googleapis/go-sql-spanner/issues/556)) ([e99a48f](https://github.com/googleapis/go-sql-spanner/commit/e99a48ff51f500640caa19713ef475e5874cfe00))
* Update dependency io.grpc:grpc-bom to v1.76.0 ([#561](https://github.com/googleapis/go-sql-spanner/issues/561)) ([fdd991b](https://github.com/googleapis/go-sql-spanner/commit/fdd991ba039b9a6409105d29e10d52b2ca041662))
* Update dependency io.netty:netty-transport-native-epoll to v4.2.7.final ([#559](https://github.com/googleapis/go-sql-spanner/issues/559)) ([5b79883](https://github.com/googleapis/go-sql-spanner/commit/5b7988325b723ac603e5e6812e847283ed5a136c))
* Update protobuf monorepo ([#562](https://github.com/googleapis/go-sql-spanner/issues/562)) ([32cd9f0](https://github.com/googleapis/go-sql-spanner/commit/32cd9f0567546be05df04455745c140424c588e4))

## [1.19.0](https://github.com/googleapis/go-sql-spanner/compare/v1.18.1...v1.19.0) (2025-10-07)


### Features

* Add authority param support to DSN ([#546](https://github.com/googleapis/go-sql-spanner/issues/546)) ([002d386](https://github.com/googleapis/go-sql-spanner/commit/002d386b88d031ad4c8e8cb98153678ad5a74cba))
* **ruby:** Add Ruby FFI wrapper for spannerlib ([#545](https://github.com/googleapis/go-sql-spanner/issues/545)) ([bb87d96](https://github.com/googleapis/go-sql-spanner/commit/bb87d9605f38cb875ec83a61a216d8697e60f490))


### Bug Fixes

* Update all dependencies ([#542](https://github.com/googleapis/go-sql-spanner/issues/542)) ([fba2986](https://github.com/googleapis/go-sql-spanner/commit/fba2986be9416ba761285645644d9a5a8eb7180b))
* Update dependency net.java.dev.jna:jna to v5.18.1 ([#544](https://github.com/googleapis/go-sql-spanner/issues/544)) ([98f2429](https://github.com/googleapis/go-sql-spanner/commit/98f24298fe58ef31ddf8a35923912e998e4d133b))
* Update module github.com/googleapis/go-sql-spanner to v1.18.1 ([#540](https://github.com/googleapis/go-sql-spanner/issues/540)) ([1eca441](https://github.com/googleapis/go-sql-spanner/commit/1eca4414dfddef2c5e9e3642712317c3929738be))

## [1.18.1](https://github.com/googleapis/go-sql-spanner/compare/v1.18.0...v1.18.1) (2025-09-23)


### Bug Fixes

* Do not return update count for queries ([#524](https://github.com/googleapis/go-sql-spanner/issues/524)) ([4403e52](https://github.com/googleapis/go-sql-spanner/commit/4403e5287515c83fb889f9e7f8a107f9cfdb1ea8))
* Update all dependencies ([#536](https://github.com/googleapis/go-sql-spanner/issues/536)) ([13bda8d](https://github.com/googleapis/go-sql-spanner/commit/13bda8dae03e8af663450e21a888808521857c81))
* Update dependency net.java.dev.jna:jna to v5.18.0 ([#538](https://github.com/googleapis/go-sql-spanner/issues/538)) ([61cc7e8](https://github.com/googleapis/go-sql-spanner/commit/61cc7e81908e9b5eef42ce2d1e6dec2ec7c044e9))
* Update module github.com/googleapis/go-sql-spanner to v1.18.0 ([#528](https://github.com/googleapis/go-sql-spanner/issues/528)) ([f5100ce](https://github.com/googleapis/go-sql-spanner/commit/f5100cec9d99099b3a538e45688f27f0c3dd0376))
* Update module github.com/testcontainers/testcontainers-go to v0.39.0 ([#535](https://github.com/googleapis/go-sql-spanner/issues/535)) ([c3a8109](https://github.com/googleapis/go-sql-spanner/commit/c3a8109084ee4a876ae5a57aec015d330e25b381))

## [1.18.0](https://github.com/googleapis/go-sql-spanner/compare/v1.17.0...v1.18.0) (2025-09-12)


### Features

* Allow DDL statements with QueryContext ([#515](https://github.com/googleapis/go-sql-spanner/issues/515)) ([aa00055](https://github.com/googleapis/go-sql-spanner/commit/aa0005553e37c52168dc4738e8f4c98cadbfe8d2))
* Support BEGIN, COMMIT and ROLLBACK statements ([#520](https://github.com/googleapis/go-sql-spanner/issues/520)) ([e88c303](https://github.com/googleapis/go-sql-spanner/commit/e88c303653fea98d715fa0d222b365094b34118a))
* Support read_lock_mode for r/w transactions ([#505](https://github.com/googleapis/go-sql-spanner/issues/505)) ([a552d5e](https://github.com/googleapis/go-sql-spanner/commit/a552d5e428a55fe5cdda1ffb1c5def1419c6f5ee))
* Use a single multiplexed session for all operations ([#500](https://github.com/googleapis/go-sql-spanner/issues/500)) ([8463a6c](https://github.com/googleapis/go-sql-spanner/commit/8463a6cb8100a48283e8bf1a10936f950d961a52))


### Bug Fixes

* Update all dependencies ([#492](https://github.com/googleapis/go-sql-spanner/issues/492)) ([6dba3cf](https://github.com/googleapis/go-sql-spanner/commit/6dba3cf1e28c6732cf023e2f244417f9844aab9b))
* Update all dependencies ([#510](https://github.com/googleapis/go-sql-spanner/issues/510)) ([31d67ce](https://github.com/googleapis/go-sql-spanner/commit/31d67ce73c017d42621f8eb9987962d0fb81e5ad))
* Update all dependencies ([#519](https://github.com/googleapis/go-sql-spanner/issues/519)) ([3aae705](https://github.com/googleapis/go-sql-spanner/commit/3aae70568e1ad67ba3ffa2485ac9bf4320f0cfe8))

## [1.17.0](https://github.com/googleapis/go-sql-spanner/compare/v1.16.3...v1.17.0) (2025-08-18)


### Features

* Return commit response for r/w transactions ([#491](https://github.com/googleapis/go-sql-spanner/issues/491)) ([463bb09](https://github.com/googleapis/go-sql-spanner/commit/463bb09d06c8ff332f819316b5debed025a3e8e2)), refs [#488](https://github.com/googleapis/go-sql-spanner/issues/488)


### Documentation

* Add snippets for PostgreSQL ([#482](https://github.com/googleapis/go-sql-spanner/issues/482)) ([c38a8e6](https://github.com/googleapis/go-sql-spanner/commit/c38a8e6b0d0ab1902774a1b3c927a1820ef91d39))

## [1.16.3](https://github.com/googleapis/go-sql-spanner/compare/v1.16.2...v1.16.3) (2025-08-06)


### Bug Fixes

* Update all dependencies ([#483](https://github.com/googleapis/go-sql-spanner/issues/483)) ([2766dfa](https://github.com/googleapis/go-sql-spanner/commit/2766dfa9613748761e9a887ed143772306040c4e))

## [1.16.2](https://github.com/googleapis/go-sql-spanner/compare/v1.16.1...v1.16.2) (2025-08-05)


### Bug Fixes

* Update all dependencies ([#479](https://github.com/googleapis/go-sql-spanner/issues/479)) ([72f39e8](https://github.com/googleapis/go-sql-spanner/commit/72f39e8e240725d3092102942fe7bb66390771c5))

## [1.16.1](https://github.com/googleapis/go-sql-spanner/compare/v1.16.0...v1.16.1) (2025-07-29)


### Bug Fixes

* Update all dependencies ([#473](https://github.com/googleapis/go-sql-spanner/issues/473)) ([bf518fb](https://github.com/googleapis/go-sql-spanner/commit/bf518fb2a142c37129abfaada0649a6ec03a2842))
* Update module github.com/testcontainers/testcontainers-go to v0.38.0 ([#474](https://github.com/googleapis/go-sql-spanner/issues/474)) ([b895055](https://github.com/googleapis/go-sql-spanner/commit/b8950554da21899909f750fed1f8fbdf1b98e2fd))

## [1.16.0](https://github.com/googleapis/go-sql-spanner/compare/v1.15.0...v1.16.0) (2025-07-03)


### Features

* Add BeginTransactionOption to configure how to begin a transaction ([21ed1e3](https://github.com/googleapis/go-sql-spanner/commit/21ed1e3a744d7052781e6f28aa7f25dc4ed891df))
* Add RunDmlBatch function with typed return value ([#471](https://github.com/googleapis/go-sql-spanner/issues/471)) ([12ead7c](https://github.com/googleapis/go-sql-spanner/commit/12ead7c5df87813b167ab9dec025cf78fee520a2))
* Return metadata and stats for client-side statements ([#470](https://github.com/googleapis/go-sql-spanner/issues/470)) ([19238ce](https://github.com/googleapis/go-sql-spanner/commit/19238cec2f77998c0e8052794be2c25167057b04))


### Bug Fixes

* Update all dependencies ([#464](https://github.com/googleapis/go-sql-spanner/issues/464)) ([574d6fe](https://github.com/googleapis/go-sql-spanner/commit/574d6fe6fa42a138b0123ac0bcf756413c87ea25))
* Use client opts to auto configure emulator instead of environment variable ([#468](https://github.com/googleapis/go-sql-spanner/issues/468)) ([a518727](https://github.com/googleapis/go-sql-spanner/commit/a5187277ae02be0e3935d746751aadd76beb0c8e))


### Performance Improvements

* Inline BeginTransaction with first statement ([21ed1e3](https://github.com/googleapis/go-sql-spanner/commit/21ed1e3a744d7052781e6f28aa7f25dc4ed891df))

## [1.15.0](https://github.com/googleapis/go-sql-spanner/compare/v1.14.0...v1.15.0) (2025-06-27)


### Features

* Add DirectExecuteQuery option ([#455](https://github.com/googleapis/go-sql-spanner/issues/455)) ([e2620e6](https://github.com/googleapis/go-sql-spanner/commit/e2620e6cdc537991f3301d0b8f71af9e69e2b479))
* Add ExecuteBatchDml func with batch result ([#454](https://github.com/googleapis/go-sql-spanner/issues/454)) ([73c3fb0](https://github.com/googleapis/go-sql-spanner/commit/73c3fb05208463822834a7b671ded42645955b6e)), refs [#377](https://github.com/googleapis/go-sql-spanner/issues/377)
* Add option to return metadata and stats ([#456](https://github.com/googleapis/go-sql-spanner/issues/456)) ([e001cd1](https://github.com/googleapis/go-sql-spanner/commit/e001cd1db3345ed9b0cf663893cff0f186f9da98))


### Bug Fixes

* Include mutations from original attempt in retry ([#463](https://github.com/googleapis/go-sql-spanner/issues/463)) ([e285310](https://github.com/googleapis/go-sql-spanner/commit/e285310e72db13edea9ba13dbd78d10231eda54b))
* Update all dependencies ([#446](https://github.com/googleapis/go-sql-spanner/issues/446)) ([3083c93](https://github.com/googleapis/go-sql-spanner/commit/3083c9372caf668e38a0a8a141c761710cbdad2c))
* Update all dependencies ([#457](https://github.com/googleapis/go-sql-spanner/issues/457)) ([62ca7b4](https://github.com/googleapis/go-sql-spanner/commit/62ca7b43012aa670c46dca01d4ba8e4fe8f0188e))
* Update module github.com/hashicorp/golang-lru to v2 ([#447](https://github.com/googleapis/go-sql-spanner/issues/447)) ([d30d6d1](https://github.com/googleapis/go-sql-spanner/commit/d30d6d1f622b172a6c58580325f663da92df2f6d))
* Update module github.com/hashicorp/golang-lru to v2 ([#452](https://github.com/googleapis/go-sql-spanner/issues/452)) ([546cdaa](https://github.com/googleapis/go-sql-spanner/commit/546cdaa6f93e35941d88d9bba024a313197d52af))
* Update module github.com/hashicorp/golang-lru to v2 ([#458](https://github.com/googleapis/go-sql-spanner/issues/458)) ([1b192c8](https://github.com/googleapis/go-sql-spanner/commit/1b192c83051620fa0fb41c9876eb1414dfd1e194))
* Wrap AlreadyExists error for instance creation when autoConfigEmulator=true ([#450](https://github.com/googleapis/go-sql-spanner/issues/450)) ([3aa5ca2](https://github.com/googleapis/go-sql-spanner/commit/3aa5ca2cada7267f0f81fc27d3ec161ee6baf664))


### Performance Improvements

* Avoid to string conversion in statement parser ([#453](https://github.com/googleapis/go-sql-spanner/issues/453)) ([e6f889a](https://github.com/googleapis/go-sql-spanner/commit/e6f889a6bd9cf3cb8d150fa529f97ac1560fa1d2))

## [1.14.0](https://github.com/googleapis/go-sql-spanner/compare/v1.13.2...v1.14.0) (2025-06-05)


### Features

* Support PostgreSQL-dialect databases ([#443](https://github.com/googleapis/go-sql-spanner/issues/443)) ([30df107](https://github.com/googleapis/go-sql-spanner/commit/30df1074644ef881d1c7993376167eb7162e53da))
* Support UUID data type ([#440](https://github.com/googleapis/go-sql-spanner/issues/440)) ([c68065d](https://github.com/googleapis/go-sql-spanner/commit/c68065d5eb44e80ef93d02bddad759e0cc1993ac))


### Bug Fixes

* Return explicit error message when using DDL statements with QueryContext ([#438](https://github.com/googleapis/go-sql-spanner/issues/438)) ([a214d86](https://github.com/googleapis/go-sql-spanner/commit/a214d86e1096eaac828434d02c1de1f93d8095c8))
* Update all dependencies ([#419](https://github.com/googleapis/go-sql-spanner/issues/419)) ([70fcee5](https://github.com/googleapis/go-sql-spanner/commit/70fcee5a50361760aa9634f4ac77499f1bf5036f))
* Update all dependencies ([#430](https://github.com/googleapis/go-sql-spanner/issues/430)) ([420902e](https://github.com/googleapis/go-sql-spanner/commit/420902e9136dbad3bbc7ac7b860e785f40944d28))
* Update module cloud.google.com/go/spanner to v1.82.0 ([#423](https://github.com/googleapis/go-sql-spanner/issues/423)) ([57881f7](https://github.com/googleapis/go-sql-spanner/commit/57881f779d6f88f8c549ac3f17cdd4af9edf1a7b))
* Update module github.com/hashicorp/golang-lru to v2 ([#444](https://github.com/googleapis/go-sql-spanner/issues/444)) ([98e3097](https://github.com/googleapis/go-sql-spanner/commit/98e30977f2287b80ba4d3cb35e13089f738e7e57))


### Performance Improvements

* Use statement cache to avoid repeated SQL string parsing ([#445](https://github.com/googleapis/go-sql-spanner/issues/445)) ([f2fbcab](https://github.com/googleapis/go-sql-spanner/commit/f2fbcabff7b94eea7e56ebf401cebe1907de0f48))

## [1.13.2](https://github.com/googleapis/go-sql-spanner/compare/v1.13.1...v1.13.2) (2025-05-14)


### Bug Fixes

* Update all dependencies ([#417](https://github.com/googleapis/go-sql-spanner/issues/417)) ([7a408a2](https://github.com/googleapis/go-sql-spanner/commit/7a408a29106102e281342acd66c25c2d74f89aec))

## [1.13.1](https://github.com/googleapis/go-sql-spanner/compare/v1.13.0...v1.13.1) (2025-04-28)


### Bug Fixes

* Skip Configurator func when marshalling to json ([#411](https://github.com/googleapis/go-sql-spanner/issues/411)) ([d30ab5e](https://github.com/googleapis/go-sql-spanner/commit/d30ab5ec44c231194fffc49c7b490e1962e588dc))

## [1.13.0](https://github.com/googleapis/go-sql-spanner/compare/v1.12.0...v1.13.0) (2025-03-28)


### Features

* Support default isolation level for connection ([#404](https://github.com/googleapis/go-sql-spanner/issues/404)) ([219fe6e](https://github.com/googleapis/go-sql-spanner/commit/219fe6e272455db1c2e9b479acaf1bf51fb9d917))
* Support isolation level REPEATABLE READ ([#403](https://github.com/googleapis/go-sql-spanner/issues/403)) ([95ef5f3](https://github.com/googleapis/go-sql-spanner/commit/95ef5f34db8abf2c77c30e1991b7b6929950c5dc))

## [1.12.0](https://github.com/googleapis/go-sql-spanner/compare/v1.11.2...v1.12.0) (2025-03-18)


### Features

* Add AutoConfigEmulator option ([#395](https://github.com/googleapis/go-sql-spanner/issues/395)) ([4193437](https://github.com/googleapis/go-sql-spanner/commit/4193437f27b419aecc7e2669543f3c931953fcc3)), refs [#384](https://github.com/googleapis/go-sql-spanner/issues/384)
* Partitioned DML as ExecOption ([#393](https://github.com/googleapis/go-sql-spanner/issues/393)) ([ac2f7f2](https://github.com/googleapis/go-sql-spanner/commit/ac2f7f29979d026619cfded186b67714d540011c)), refs [#378](https://github.com/googleapis/go-sql-spanner/issues/378)
* Use retry delay for aborted read/write transactions ([#398](https://github.com/googleapis/go-sql-spanner/issues/398)) ([b357353](https://github.com/googleapis/go-sql-spanner/commit/b357353b089c757c5f33d693bb18505902f5b307))


### Bug Fixes

* Protect transaction runner from panic in tx func ([#394](https://github.com/googleapis/go-sql-spanner/issues/394)) ([0dc0845](https://github.com/googleapis/go-sql-spanner/commit/0dc0845e56ca8a97fd76b6513c00fde87e67b939)), refs [#386](https://github.com/googleapis/go-sql-spanner/issues/386)

## [1.11.2](https://github.com/googleapis/go-sql-spanner/compare/v1.11.1...v1.11.2) (2025-03-06)


### Performance Improvements

* Use last_statement optimization for auto-commit ([#387](https://github.com/googleapis/go-sql-spanner/issues/387)) ([21f4923](https://github.com/googleapis/go-sql-spanner/commit/21f4923ce1536f2b6e99973d6d804a277f5af863))

## [1.11.1](https://github.com/googleapis/go-sql-spanner/compare/v1.11.0...v1.11.1) (2025-02-14)


### Bug Fixes

* Session leak when tx was aborted during commit ([#382](https://github.com/googleapis/go-sql-spanner/issues/382)) ([1bccea5](https://github.com/googleapis/go-sql-spanner/commit/1bccea5dfec553af94a78d22420d71c7b2bda84b)), refs [#380](https://github.com/googleapis/go-sql-spanner/issues/380)


### Documentation

* Add samples for getting started guide ([#361](https://github.com/googleapis/go-sql-spanner/issues/361)) ([da4e3c8](https://github.com/googleapis/go-sql-spanner/commit/da4e3c8c1f3adcf2567d45fc89311cb3865bb846))

## [1.11.0](https://github.com/googleapis/go-sql-spanner/compare/v1.10.1...v1.11.0) (2025-02-10)


### Features

* DML auto-batching ([#366](https://github.com/googleapis/go-sql-spanner/issues/366)) ([73db4a3](https://github.com/googleapis/go-sql-spanner/commit/73db4a356f44855c301098cdaf689a8e4ac122db))
* Option for decode to native array ([#369](https://github.com/googleapis/go-sql-spanner/issues/369)) ([05952e0](https://github.com/googleapis/go-sql-spanner/commit/05952e0cc56e7cc6c47b006c4d2cac5a730c9193))
* Partitioned queries ([#351](https://github.com/googleapis/go-sql-spanner/issues/351)) ([86d1922](https://github.com/googleapis/go-sql-spanner/commit/86d19228548a378be3b79f37ff8413a587cfec0b))
* Support LastInsertId in transactions ([#372](https://github.com/googleapis/go-sql-spanner/issues/372)) ([eb9a4ef](https://github.com/googleapis/go-sql-spanner/commit/eb9a4efcc4d33b984dfd83389c5e04eee79121bc)), refs [#346](https://github.com/googleapis/go-sql-spanner/issues/346)
* Support LastInsertId outside explicit transactions ([#362](https://github.com/googleapis/go-sql-spanner/issues/362)) ([8d38601](https://github.com/googleapis/go-sql-spanner/commit/8d386016ac62b2315003e3668c1e37776c7b6335)), refs [#346](https://github.com/googleapis/go-sql-spanner/issues/346)

## [1.10.1](https://github.com/googleapis/go-sql-spanner/compare/v1.10.0...v1.10.1) (2025-01-30)


### Bug Fixes

* Prepared statements should also support valuer/scanner ([#365](https://github.com/googleapis/go-sql-spanner/issues/365)) ([4d13c65](https://github.com/googleapis/go-sql-spanner/commit/4d13c6596919b6b12d5a3a07695dbfd2a83f5a04))

## [1.10.0](https://github.com/googleapis/go-sql-spanner/compare/v1.9.0...v1.10.0) (2025-01-27)


### Features

* Add CreateConnector with support for custom config ([#336](https://github.com/googleapis/go-sql-spanner/issues/336)) ([dc5df2f](https://github.com/googleapis/go-sql-spanner/commit/dc5df2f32a666b4cfb5f47945853ba6f0efe2711))
* Add DecodeOption for returning protobuf values ([#341](https://github.com/googleapis/go-sql-spanner/issues/341)) ([1b71476](https://github.com/googleapis/go-sql-spanner/commit/1b71476350dd06147c09316c0b48690e6fb837a3)), refs [#284](https://github.com/googleapis/go-sql-spanner/issues/284)
* Add structured logger ([#345](https://github.com/googleapis/go-sql-spanner/issues/345)) ([5f7b8db](https://github.com/googleapis/go-sql-spanner/commit/5f7b8db3f4acc0de55b74bbdf0d0008b0b8dd3bc))
* Begin read/write transaction with options ([#355](https://github.com/googleapis/go-sql-spanner/issues/355)) ([66495ab](https://github.com/googleapis/go-sql-spanner/commit/66495ab5a66201a807fd4e633284c22b856d3484))
* Read-only transaction with options ([#352](https://github.com/googleapis/go-sql-spanner/issues/352)) ([9dea151](https://github.com/googleapis/go-sql-spanner/commit/9dea151dacf8c07d2d21faa0e5ca1dc0ba57a95d))
* Return PROTO columns as bytes and integers ([#342](https://github.com/googleapis/go-sql-spanner/issues/342)) ([bdd56df](https://github.com/googleapis/go-sql-spanner/commit/bdd56df8ccb7ecb6dc1ba24cd540ac33b0f66fcc)), refs [#333](https://github.com/googleapis/go-sql-spanner/issues/333)
* Support GRAPH and pipe syntax ([#334](https://github.com/googleapis/go-sql-spanner/issues/334)) ([738daa8](https://github.com/googleapis/go-sql-spanner/commit/738daa8e2e3cfe3fa2feb7e782b43e6340befa4a))
* Support max_commit_delay ([#347](https://github.com/googleapis/go-sql-spanner/issues/347)) ([a040588](https://github.com/googleapis/go-sql-spanner/commit/a0405885e89da3301ae77e56257bbe7d74e9d1dd))
* Support transaction and statement tags ([#338](https://github.com/googleapis/go-sql-spanner/issues/338)) ([6fc41dd](https://github.com/googleapis/go-sql-spanner/commit/6fc41dd2d966a10d34529ed52b8371df540eca5c))


### Bug Fixes

* DML with THEN RETURN used read-only transaction ([#339](https://github.com/googleapis/go-sql-spanner/issues/339)) ([ae36d4c](https://github.com/googleapis/go-sql-spanner/commit/ae36d4ceee8b1a62ea6b18d43bfbacbb0b84f0f3)), refs [#235](https://github.com/googleapis/go-sql-spanner/issues/235)


### Documentation

* Add connect sample ([#360](https://github.com/googleapis/go-sql-spanner/issues/360)) ([89931c2](https://github.com/googleapis/go-sql-spanner/commit/89931c2dc9fb8cdf7c44e2f3e16670c87b6391af))
* Add DirectedRead sample ([#349](https://github.com/googleapis/go-sql-spanner/issues/349)) ([0f62ec5](https://github.com/googleapis/go-sql-spanner/commit/0f62ec5b4031acbde5c4afeb99ce9855eb52a5cc))
* Add sample for query parameters ([#359](https://github.com/googleapis/go-sql-spanner/issues/359)) ([f534d01](https://github.com/googleapis/go-sql-spanner/commit/f534d013f24efe16c16994fccbec83605f91626a))

## [1.9.0](https://github.com/googleapis/go-sql-spanner/compare/v1.8.0...v1.9.0) (2024-11-22)


### Features

* **.github:** Add staticcheck ([#326](https://github.com/googleapis/go-sql-spanner/issues/326)) ([9d4f987](https://github.com/googleapis/go-sql-spanner/commit/9d4f98704e44554cf3d155b87a44051844dea578))
* Add isolation level option for disabling internal retries ([#327](https://github.com/googleapis/go-sql-spanner/issues/327)) ([118a177](https://github.com/googleapis/go-sql-spanner/commit/118a177855fcc7a14a95e357e1e92c8279c0d0a7))
* Add option for disabling native metrics ([#323](https://github.com/googleapis/go-sql-spanner/issues/323)) ([3c45d27](https://github.com/googleapis/go-sql-spanner/commit/3c45d2748213d9a571952f847b45b2843f1b5a29)), refs [#310](https://github.com/googleapis/go-sql-spanner/issues/310)


### Bug Fixes

* **benchmarks:** Staticcheck errors ([#325](https://github.com/googleapis/go-sql-spanner/issues/325)) ([0ed841e](https://github.com/googleapis/go-sql-spanner/commit/0ed841e037dce1c160e2e8058647f0d615a911d3))


### Performance Improvements

* Use resetForRetry for retrying aborted transactions ([#319](https://github.com/googleapis/go-sql-spanner/issues/319)) ([1ceb9ee](https://github.com/googleapis/go-sql-spanner/commit/1ceb9ee4a780b51e0fa9889719d4e67245ccb825))


### Documentation

* Add missing conn.Close() calls ([#324](https://github.com/googleapis/go-sql-spanner/issues/324)) ([b4803a6](https://github.com/googleapis/go-sql-spanner/commit/b4803a6488b11b7216e2f4c541eadbd99e53cce2))

## [1.8.0](https://github.com/googleapis/go-sql-spanner/compare/v1.7.4...v1.8.0) (2024-11-14)


### Features

* Add connection property for enableEndToEndTracing ([#307](https://github.com/googleapis/go-sql-spanner/issues/307)) ([c39f57f](https://github.com/googleapis/go-sql-spanner/commit/c39f57f06cbccd7cdde1091c844a916fddc3d67b))
* Add method for getting batched statements ([#318](https://github.com/googleapis/go-sql-spanner/issues/318)) ([03d4818](https://github.com/googleapis/go-sql-spanner/commit/03d4818582030e24fb48b96a911ef313c33d701b))
* Add transaction runner for better transaction retries ([#315](https://github.com/googleapis/go-sql-spanner/issues/315)) ([3731176](https://github.com/googleapis/go-sql-spanner/commit/3731176c8f2aed8101a6e726c9c8a66b13525d02))
* Expose underlying *spanner.Client ([#313](https://github.com/googleapis/go-sql-spanner/issues/313)) ([29e69c7](https://github.com/googleapis/go-sql-spanner/commit/29e69c7c4d98782c6bec45934911efdd84371f74))


### Bug Fixes

* Autoremove container in examples ([#314](https://github.com/googleapis/go-sql-spanner/issues/314)) ([51a9a54](https://github.com/googleapis/go-sql-spanner/commit/51a9a5451688f6beac876fbb73998268b8f24b56))
* Return error when value conversion is missing ([#311](https://github.com/googleapis/go-sql-spanner/issues/311)) ([a0bc939](https://github.com/googleapis/go-sql-spanner/commit/a0bc93948f4f43b2b550cba8cf40a24043933528)), refs [#309](https://github.com/googleapis/go-sql-spanner/issues/309)

## [1.7.4](https://github.com/googleapis/go-sql-spanner/compare/v1.7.3...v1.7.4) (2024-10-16)


### Bug Fixes

* Data-race with concurrent scan and close ([#304](https://github.com/googleapis/go-sql-spanner/issues/304)) ([cdbea5c](https://github.com/googleapis/go-sql-spanner/commit/cdbea5c87f90c1db40f84a837a1b8ace187dc64f))

## [1.7.3](https://github.com/googleapis/go-sql-spanner/compare/v1.7.2...v1.7.3) (2024-10-08)


### Bug Fixes

* Avoid session leak on transaction retry ([#300](https://github.com/googleapis/go-sql-spanner/issues/300)) ([#301](https://github.com/googleapis/go-sql-spanner/issues/301)) ([129248c](https://github.com/googleapis/go-sql-spanner/commit/129248c4caa86ba41e2d9b27a9a6c9a0533fd302))

## [1.7.2](https://github.com/googleapis/go-sql-spanner/compare/v1.7.1...v1.7.2) (2024-09-30)


### Bug Fixes

* Do not panic when nil is passed in as a query parameter to a pointer of type that implements driver.Valuer via a value receiver ([#296](https://github.com/googleapis/go-sql-spanner/issues/296)) ([816847b](https://github.com/googleapis/go-sql-spanner/commit/816847b09031a272af228350448d774d97ee6d7b))

## [1.7.1](https://github.com/googleapis/go-sql-spanner/compare/v1.7.0...v1.7.1) (2024-08-29)


### Bug Fixes

* Driver.Valuer method was being ignored ([#289](https://github.com/googleapis/go-sql-spanner/issues/289)) ([78fb05d](https://github.com/googleapis/go-sql-spanner/commit/78fb05dedbb13e1fce54accc795d49c1d7425f2e)), refs [#281](https://github.com/googleapis/go-sql-spanner/issues/281)
* Reconnect after all idle connections close ([#290](https://github.com/googleapis/go-sql-spanner/issues/290)) ([b0cdd9d](https://github.com/googleapis/go-sql-spanner/commit/b0cdd9d568b0fa5f55884a5ac701c14f8720dbaa))

## [1.7.0](https://github.com/googleapis/go-sql-spanner/compare/v1.6.0...v1.7.0) (2024-08-23)


### Features

* Support structs in queries ([#282](https://github.com/googleapis/go-sql-spanner/issues/282)) ([21f8b75](https://github.com/googleapis/go-sql-spanner/commit/21f8b75ae3fcfd0de3751fc8a6639d9289a35fe0)), refs [#281](https://github.com/googleapis/go-sql-spanner/issues/281)

## [1.6.0](https://github.com/googleapis/go-sql-spanner/compare/v1.5.0...v1.6.0) (2024-07-14)


### Features

* Add uint64 support ([#272](https://github.com/googleapis/go-sql-spanner/issues/272)) ([5ed831a](https://github.com/googleapis/go-sql-spanner/commit/5ed831a5739753e67679ca237372eebc54de5091))

## [1.5.0](https://github.com/googleapis/go-sql-spanner/compare/v1.4.0...v1.5.0) (2024-07-01)


### Features

* Add -race to testing ([#263](https://github.com/googleapis/go-sql-spanner/issues/263)) ([3af784b](https://github.com/googleapis/go-sql-spanner/commit/3af784b0a786c7079f14a63cbef5da4ad7ad3138))
* Add fuzzing for statement parser ([#250](https://github.com/googleapis/go-sql-spanner/issues/250)) ([2e74813](https://github.com/googleapis/go-sql-spanner/commit/2e7481307b02ec2deb98599e22362ee727d0fc1b))
* Add int support ([#260](https://github.com/googleapis/go-sql-spanner/issues/260)) ([ec15462](https://github.com/googleapis/go-sql-spanner/commit/ec1546238603f409a0aba6627459365c46a92c2b)), refs [#257](https://github.com/googleapis/go-sql-spanner/issues/257)
* **examples/data-types:** Add float32 ([#261](https://github.com/googleapis/go-sql-spanner/issues/261)) ([4d6d1ef](https://github.com/googleapis/go-sql-spanner/commit/4d6d1ef0856cd6b964675cb64a3f4c7335e010dc))


### Bug Fixes

* []*int and []*uint ([#267](https://github.com/googleapis/go-sql-spanner/issues/267)) ([d24b55a](https://github.com/googleapis/go-sql-spanner/commit/d24b55ade2c4c4f5ce01d1f3fcbec41e6ad0d50c))
* **examples:** Make compilable and add a test runner for the samples ([#256](https://github.com/googleapis/go-sql-spanner/issues/256)) ([b9c0b4d](https://github.com/googleapis/go-sql-spanner/commit/b9c0b4d5e5fbfdb3bb358d9a54f66029855a0b2f))
* Prevent potential panic in RemoveStatementHint ([#253](https://github.com/googleapis/go-sql-spanner/issues/253)) ([7d7155b](https://github.com/googleapis/go-sql-spanner/commit/7d7155b2bbc430ed88420d8bf92abbb59638adb4)), refs [#251](https://github.com/googleapis/go-sql-spanner/issues/251)

## [1.4.0](https://github.com/googleapis/go-sql-spanner/compare/v1.3.1...v1.4.0) (2024-05-30)


### Features

* Add exclude_txn_from_change_streams variable ([#236](https://github.com/googleapis/go-sql-spanner/issues/236)) ([ad95d85](https://github.com/googleapis/go-sql-spanner/commit/ad95d8522eb5ca12be089a5cd235a10aa81b0bfd))


### Bug Fixes

* **deps:** Update google.golang.org/genproto/googleapis/rpc digest to 5315273 ([#239](https://github.com/googleapis/go-sql-spanner/issues/239)) ([a39bb8f](https://github.com/googleapis/go-sql-spanner/commit/a39bb8f6e966335531114aadd49f01ddbf072e8a))
* **deps:** Update module cloud.google.com/go to v0.113.0 ([#232](https://github.com/googleapis/go-sql-spanner/issues/232)) ([c2dd030](https://github.com/googleapis/go-sql-spanner/commit/c2dd0303a8b788947e4190659ae87dd67dbf941e))
* **deps:** Update module cloud.google.com/go/longrunning to v0.5.7 ([#228](https://github.com/googleapis/go-sql-spanner/issues/228)) ([cf3cafc](https://github.com/googleapis/go-sql-spanner/commit/cf3cafcd58160076e97bff6e6cc10f72904226d9))
* **deps:** Update module github.com/googleapis/go-sql-spanner to v1.3.1 ([#226](https://github.com/googleapis/go-sql-spanner/issues/226)) ([6ffc02d](https://github.com/googleapis/go-sql-spanner/commit/6ffc02df3b01691100f1a76532cdc109ff807f20))
* **deps:** Update module google.golang.org/api to v0.180.0 ([#227](https://github.com/googleapis/go-sql-spanner/issues/227)) ([926f621](https://github.com/googleapis/go-sql-spanner/commit/926f6214f58f1e60973c000c45be07a232b4649a))
* **deps:** Update module google.golang.org/genproto to v0.0.0-20240509183442-62759503f434 ([#229](https://github.com/googleapis/go-sql-spanner/issues/229)) ([42744bc](https://github.com/googleapis/go-sql-spanner/commit/42744bc8f73d32940629249789cff67a63f4067c))
* **deps:** Update module google.golang.org/genproto/googleapis/rpc to v0.0.0-20240509183442-62759503f434 ([#230](https://github.com/googleapis/go-sql-spanner/issues/230)) ([778aa45](https://github.com/googleapis/go-sql-spanner/commit/778aa45f4a9e1b70dd0cd040e89336c75fa0821a))
* **deps:** Update module google.golang.org/protobuf to v1.34.1 ([#233](https://github.com/googleapis/go-sql-spanner/issues/233)) ([72c5b71](https://github.com/googleapis/go-sql-spanner/commit/72c5b713a749d0f43a03dbad92ca76f583218c55))
* Support reusing named parameters ([#240](https://github.com/googleapis/go-sql-spanner/issues/240)) ([c7140a2](https://github.com/googleapis/go-sql-spanner/commit/c7140a2a4b568d81969949dd76525b67606f04ee))

## [1.3.1](https://github.com/googleapis/go-sql-spanner/compare/v1.3.0...v1.3.1) (2024-04-19)


### Bug Fixes

* **deps:** Update google.golang.org/genproto/googleapis/rpc digest to 6e1732d ([#210](https://github.com/googleapis/go-sql-spanner/issues/210)) ([adeee59](https://github.com/googleapis/go-sql-spanner/commit/adeee596a12d16788d4787524929b8671cc59786))
* **deps:** Update google.golang.org/genproto/googleapis/rpc digest to 8c6c420 ([#215](https://github.com/googleapis/go-sql-spanner/issues/215)) ([7085e4c](https://github.com/googleapis/go-sql-spanner/commit/7085e4cfea014707a35af6c9612f734fa26f3012))
* **deps:** Update module cloud.google.com/go to v0.112.2 ([#217](https://github.com/googleapis/go-sql-spanner/issues/217)) ([cc65283](https://github.com/googleapis/go-sql-spanner/commit/cc6528320afe1079cd6ebc2999ffe3d3d596fd17))
* **deps:** Update module cloud.google.com/go/longrunning to v0.5.6 ([#211](https://github.com/googleapis/go-sql-spanner/issues/211)) ([8c8a7d8](https://github.com/googleapis/go-sql-spanner/commit/8c8a7d824c5ca19b013787e0aca53d60154750b8))
* **deps:** Update module cloud.google.com/go/spanner to v1.60.0 ([#216](https://github.com/googleapis/go-sql-spanner/issues/216)) ([b22e7a6](https://github.com/googleapis/go-sql-spanner/commit/b22e7a6c4670dad5f481989ed8dbbc5dd5ef3dee))
* **deps:** Update module github.com/googleapis/go-sql-spanner to v1.3.0 ([#212](https://github.com/googleapis/go-sql-spanner/issues/212)) ([8066ff1](https://github.com/googleapis/go-sql-spanner/commit/8066ff13f9981460903fd0f0eea7be7a339a5b43))
* **deps:** Update module google.golang.org/api to v0.174.0 ([#218](https://github.com/googleapis/go-sql-spanner/issues/218)) ([2ef46fc](https://github.com/googleapis/go-sql-spanner/commit/2ef46fce92c691cfe3fc886425331aee57d67143))
* **deps:** Update module google.golang.org/grpc to v1.63.2 ([#221](https://github.com/googleapis/go-sql-spanner/issues/221)) ([69840c4](https://github.com/googleapis/go-sql-spanner/commit/69840c4b2aa226bc7f6c3deac043c5d63f450799))

## [1.3.0](https://github.com/googleapis/go-sql-spanner/compare/v1.2.1...v1.3.0) (2024-03-14)


### Features

* Support float32 data type ([#208](https://github.com/googleapis/go-sql-spanner/issues/208)) ([7db1b8f](https://github.com/googleapis/go-sql-spanner/commit/7db1b8f0be6f60a4d20f206bcebbebedd5f2d460))


### Bug Fixes

* **deps:** Update google.golang.org/genproto/googleapis/rpc digest to c811ad7 ([#194](https://github.com/googleapis/go-sql-spanner/issues/194)) ([e58c5b6](https://github.com/googleapis/go-sql-spanner/commit/e58c5b6888078f61fba743393151f058302ff720))
* **deps:** Update module cloud.google.com/go/spanner to v1.59.0 ([#196](https://github.com/googleapis/go-sql-spanner/issues/196)) ([e03a9b1](https://github.com/googleapis/go-sql-spanner/commit/e03a9b14854560e7f85a8405876d03cbc753b32a))
* **deps:** Update module github.com/googleapis/go-sql-spanner to v1.2.1 ([#197](https://github.com/googleapis/go-sql-spanner/issues/197)) ([6c94089](https://github.com/googleapis/go-sql-spanner/commit/6c940890863a720e1849ab9946c90f4b4b3debd9))
* **deps:** Update module google.golang.org/grpc to v1.62.1 ([#195](https://github.com/googleapis/go-sql-spanner/issues/195)) ([606e7dc](https://github.com/googleapis/go-sql-spanner/commit/606e7dc07f272dd3a0999859ad2af10e6d964189))

## [1.2.1](https://github.com/googleapis/go-sql-spanner/compare/v1.2.0...v1.2.1) (2024-02-05)


### Bug Fixes

* Support uint query params ([#190](https://github.com/googleapis/go-sql-spanner/issues/190)) ([e3e2a9a](https://github.com/googleapis/go-sql-spanner/commit/e3e2a9a9fd14f2a4940dd24e73a5a79aa0431580))


### Documentation

* Add link to pgx sample for PGAdapter ([#191](https://github.com/googleapis/go-sql-spanner/issues/191)) ([e9f8e90](https://github.com/googleapis/go-sql-spanner/commit/e9f8e901b5cc345344d9369b92df8d093b4d47a8))

## [1.2.0](https://github.com/googleapis/go-sql-spanner/compare/v1.1.1...v1.2.0) (2024-02-05)


### Features

* Support of uint for gorm.Model  ([#173](https://github.com/googleapis/go-sql-spanner/issues/173)) ([b56bfa8](https://github.com/googleapis/go-sql-spanner/commit/b56bfa8df549780852674f178a1c06f56f0f4c45))


### Bug Fixes

* **deps:** Update google.golang.org/genproto digest to 1f4bbc5 ([#164](https://github.com/googleapis/go-sql-spanner/issues/164)) ([13ae178](https://github.com/googleapis/go-sql-spanner/commit/13ae17898fc30b3cf8ca24320899ae04ed86d8a7))
* **deps:** Update google.golang.org/genproto/googleapis/rpc digest to 1f4bbc5 ([#165](https://github.com/googleapis/go-sql-spanner/issues/165)) ([d1b6ab4](https://github.com/googleapis/go-sql-spanner/commit/d1b6ab4737037b7997c3ccaea9ba2cf109948695))
* **deps:** Update module cloud.google.com/go/longrunning to v0.5.5 ([#169](https://github.com/googleapis/go-sql-spanner/issues/169)) ([7bea3f5](https://github.com/googleapis/go-sql-spanner/commit/7bea3f5597b8d7f3dbdec56faf63dc0538874708))
* **deps:** Update module cloud.google.com/go/spanner to v1.56.0 ([#178](https://github.com/googleapis/go-sql-spanner/issues/178)) ([c6f7169](https://github.com/googleapis/go-sql-spanner/commit/c6f7169158dcb471529fbd8d75013e1a86e38519))
* **deps:** Update module github.com/google/uuid to v1.6.0 ([#181](https://github.com/googleapis/go-sql-spanner/issues/181)) ([add2822](https://github.com/googleapis/go-sql-spanner/commit/add282209e18108f9d318a4e477f05fbe509920c))
* **deps:** Update module github.com/googleapis/go-sql-spanner to v1.1.1 ([#162](https://github.com/googleapis/go-sql-spanner/issues/162)) ([aa9c4a0](https://github.com/googleapis/go-sql-spanner/commit/aa9c4a07fc3b15f4f1e5e61cc78257e5dbbdca4c))
* **deps:** Update module google.golang.org/api to v0.161.0 ([#182](https://github.com/googleapis/go-sql-spanner/issues/182)) ([bd33213](https://github.com/googleapis/go-sql-spanner/commit/bd33213dc437c900b1b11f05ef9e4600381f7e0c))


### Documentation

* Clarify postgresql support ([#186](https://github.com/googleapis/go-sql-spanner/issues/186)) ([4aa18f6](https://github.com/googleapis/go-sql-spanner/commit/4aa18f64cabe252f71612294127b9791eb90072c))

## [1.1.1](https://github.com/googleapis/go-sql-spanner/compare/v1.1.0...v1.1.1) (2023-09-29)


### Bug Fixes

* Initalize the connectors map to avoid nil pointer exception ([#158](https://github.com/googleapis/go-sql-spanner/issues/158)) ([ec69c32](https://github.com/googleapis/go-sql-spanner/commit/ec69c321262631c3cdc4369c01ed8abc6932792f))

## [1.1.0](https://github.com/googleapis/go-sql-spanner/compare/v1.0.1...v1.1.0) (2023-07-05)


### Features

* Add missing spanner config properties ([#152](https://github.com/googleapis/go-sql-spanner/issues/152)) ([c6bda23](https://github.com/googleapis/go-sql-spanner/commit/c6bda23e86f3679bb48c33e19ebf413ca984a4ee))
* **driver:** Replace `value.Value` with `Value()` return ([#139](https://github.com/googleapis/go-sql-spanner/issues/139)) ([6f2b96e](https://github.com/googleapis/go-sql-spanner/commit/6f2b96ea14d87a3edfdbaa0738139cd09862e618))

## [1.0.1](https://github.com/googleapis/go-sql-spanner/compare/v1.0.0...v1.0.1) (2023-03-06)


### Bug Fixes

* **deps:** Update module github.com/googleapis/go-sql-spanner to v1 ([#125](https://github.com/googleapis/go-sql-spanner/issues/125)) ([e1ba360](https://github.com/googleapis/go-sql-spanner/commit/e1ba360543b59ae930b4228a03b94cc724dd14d3))

## [1.0.0](https://github.com/googleapis/go-sql-spanner/compare/v1.0.0...v1.0.0) (2022-09-15)


### Features

* Add ARRAY support ([#19](https://github.com/googleapis/go-sql-spanner/issues/19)) ([6b1556a](https://github.com/googleapis/go-sql-spanner/commit/6b1556a8db409fbab0998fdcde59521b26495472))
* Add client side statement parser ([#38](https://github.com/googleapis/go-sql-spanner/issues/38)) ([969bf52](https://github.com/googleapis/go-sql-spanner/commit/969bf52b2cda303349746de9730557242082893c))
* Add support for JSON data type ([#39](https://github.com/googleapis/go-sql-spanner/issues/39)) ([ef52036](https://github.com/googleapis/go-sql-spanner/commit/ef5203657aa8e2173e387ea6aede02d457577790))
* Add support for stale reads ([#44](https://github.com/googleapis/go-sql-spanner/issues/44)) ([2e3a264](https://github.com/googleapis/go-sql-spanner/commit/2e3a2645073d7c9174b3aec934c1e1fcbb06534c))
* Add support of positional parameter in the queries ([#110](https://github.com/googleapis/go-sql-spanner/issues/110)) ([a71a457](https://github.com/googleapis/go-sql-spanner/commit/a71a457261ea8e522d320726a8aeea6768f08acf))
* Allow host in dsn and use statement based transactions ([#10](https://github.com/googleapis/go-sql-spanner/issues/10)) ([0528e13](https://github.com/googleapis/go-sql-spanner/commit/0528e13eed6ccb0b71636554f79c9d278242987c))
* Create standalone samples that run against emulator ([#30](https://github.com/googleapis/go-sql-spanner/issues/30)) ([22b127e](https://github.com/googleapis/go-sql-spanner/commit/22b127e111dc7f8e3a8dfb83e1f3dd736640fcaf))
* Support getting the commit timestamp of a transaction or statement ([#52](https://github.com/googleapis/go-sql-spanner/issues/52)) ([802e7be](https://github.com/googleapis/go-sql-spanner/commit/802e7be6dd18dd6c75991bc129116892a45de944))
* Support mutations ([#43](https://github.com/googleapis/go-sql-spanner/issues/43)) ([2d698b7](https://github.com/googleapis/go-sql-spanner/commit/2d698b754205888fcd4487ec0793c956f42bbf56))


### Bug Fixes

* Add ddl support and change tests to run ddl from driver ([259f98b](https://github.com/googleapis/go-sql-spanner/commit/259f98b017849d158ff799de5c947bb0c39eb4f2))
* Added ddl support to driver, changed tests to call driver rather than api directly ([a9c4c8a](https://github.com/googleapis/go-sql-spanner/commit/a9c4c8a50b3823d2eff368fd672dd7e4adfff1f5))
* Allow users to specify custom credentials ([#57](https://github.com/googleapis/go-sql-spanner/issues/57)) ([1715929](https://github.com/googleapis/go-sql-spanner/commit/171592955606f2b7ff3313d2ab6ddf17ea785f3b))
* Always set a value for dest in Next ([#34](https://github.com/googleapis/go-sql-spanner/issues/34)) ([7b8190c](https://github.com/googleapis/go-sql-spanner/commit/7b8190cbb3d63eac2f4b311208d1da7ea282436b))
* Check named value parameter types ([#35](https://github.com/googleapis/go-sql-spanner/issues/35)) ([f260dd2](https://github.com/googleapis/go-sql-spanner/commit/f260dd247f6a5c69d0d8ec1ac0fb7136f978ae05))
* **deps:** Update all modules ([#108](https://github.com/googleapis/go-sql-spanner/issues/108)) ([2d13f6d](https://github.com/googleapis/go-sql-spanner/commit/2d13f6dcc272d3354a1ebe001fc711e731540aca))
* **deps:** Update google.golang.org/genproto commit hash ([#78](https://github.com/googleapis/go-sql-spanner/issues/78)) ([c9ed2ac](https://github.com/googleapis/go-sql-spanner/commit/c9ed2ac088d9b2bd4cc3bcb613aa0595b1ef9b73))
* **deps:** Update google.golang.org/genproto commit hash to 1739428 ([#81](https://github.com/googleapis/go-sql-spanner/issues/81)) ([3f6ba94](https://github.com/googleapis/go-sql-spanner/commit/3f6ba948cc361edd4190392a629dbef764979ee2))
* **deps:** Update module cloud.google.com/go to v0.100.2 ([#71](https://github.com/googleapis/go-sql-spanner/issues/71)) ([cac55f0](https://github.com/googleapis/go-sql-spanner/commit/cac55f092744104371fa6e539928b2bf73fae1ab))
* **deps:** Update module cloud.google.com/go to v0.102.1 ([#103](https://github.com/googleapis/go-sql-spanner/issues/103)) ([23d315e](https://github.com/googleapis/go-sql-spanner/commit/23d315e644d740a77ff39ac6d1553db81229f2c7))
* **deps:** Update module cloud.google.com/go/spanner to v1.29.0 ([#74](https://github.com/googleapis/go-sql-spanner/issues/74)) ([9a676ba](https://github.com/googleapis/go-sql-spanner/commit/9a676bad33664faf2e6ce937a6c7393407545723))
* **deps:** Update module github.com/google/go-cmp to v0.5.7 ([#80](https://github.com/googleapis/go-sql-spanner/issues/80)) ([cae3a7a](https://github.com/googleapis/go-sql-spanner/commit/cae3a7a7e7ed3d0b9427ebf192a4ad55a7e08728))
* **deps:** Update module github.com/google/uuid to v1.3.0 ([#75](https://github.com/googleapis/go-sql-spanner/issues/75)) ([2072930](https://github.com/googleapis/go-sql-spanner/commit/2072930d8a8171d96a08c7be86578dca0b40b60a))
* **deps:** Update module google.golang.org/api to v0.68.0 ([#76](https://github.com/googleapis/go-sql-spanner/issues/76)) ([8af9417](https://github.com/googleapis/go-sql-spanner/commit/8af94172388cf28a2b8e9dd63e2bd7b40a262a0f))
* **deps:** Update module google.golang.org/grpc to v1.44.0 ([#82](https://github.com/googleapis/go-sql-spanner/issues/82)) ([7b20269](https://github.com/googleapis/go-sql-spanner/commit/7b2026924b9efbdb3ace243596ae978542f2b18b))
* Do not parse hints as parameters ([#45](https://github.com/googleapis/go-sql-spanner/issues/45)) ([56243a5](https://github.com/googleapis/go-sql-spanner/commit/56243a5a1169e86b3b14c02ab5c47a4b950a7f14))
* Pass userAgent in client config ([#118](https://github.com/googleapis/go-sql-spanner/issues/118)) ([2c97068](https://github.com/googleapis/go-sql-spanner/commit/2c97068e002c3c83acb9f181908cf2cbe025e516))
* Race condition when opening multiple connections in parallel as first action ([#59](https://github.com/googleapis/go-sql-spanner/issues/59)) ([0971f81](https://github.com/googleapis/go-sql-spanner/commit/0971f81129f36f519a4c1385a3cd634fa4492c3e))
* Refuse DDL during transactions ([#41](https://github.com/googleapis/go-sql-spanner/issues/41)) ([4e7fa97](https://github.com/googleapis/go-sql-spanner/commit/4e7fa97469752d1605b2af80997a03fd1005b5d9)), refs [#31](https://github.com/googleapis/go-sql-spanner/issues/31)
* Standardize returned errors ([#32](https://github.com/googleapis/go-sql-spanner/issues/32)) ([e780348](https://github.com/googleapis/go-sql-spanner/commit/e7803486f424d579c1b356cf7a500fbb62ac6040)), refs [#14](https://github.com/googleapis/go-sql-spanner/issues/14)
* Use correct type for decoding bytes ([49d08fc](https://github.com/googleapis/go-sql-spanner/commit/49d08fc7ade3559774c88a87b16d13d67c1eef57))


### Documentation

* Add comments to all samples to document what they do and how to use them ([#46](https://github.com/googleapis/go-sql-spanner/issues/46)) ([17a434f](https://github.com/googleapis/go-sql-spanner/commit/17a434f71d6d682ce7974b50f57e6a4193c4f892))
* Add DDL batch sample ([#48](https://github.com/googleapis/go-sql-spanner/issues/48)) ([82a23e4](https://github.com/googleapis/go-sql-spanner/commit/82a23e44db5752d4310133597183ee7967d0efea))
* Add documentation about contributing ([fd70120](https://github.com/googleapis/go-sql-spanner/commit/fd70120b979887d389633a8ffcb8fb647b163cbb))
* Add sample for all data types ([#51](https://github.com/googleapis/go-sql-spanner/issues/51)) ([5a0129b](https://github.com/googleapis/go-sql-spanner/commit/5a0129b45ea0a3b89d900024b99115523de8b8d7))
* Add sample for DML batches ([#49](https://github.com/googleapis/go-sql-spanner/issues/49)) ([bac4a4c](https://github.com/googleapis/go-sql-spanner/commit/bac4a4cef1f628918b925a1dc944ab7e3c732480))
* Add sample for PDML ([#53](https://github.com/googleapis/go-sql-spanner/issues/53)) ([9bd832b](https://github.com/googleapis/go-sql-spanner/commit/9bd832bec3a988c0b322a0563b7300b2c4e09e89))
* Add sample for read-only transaction ([#47](https://github.com/googleapis/go-sql-spanner/issues/47)) ([306c4ea](https://github.com/googleapis/go-sql-spanner/commit/306c4eae4dfef0f38d4c24177206c05092918ab5))
* Cleanup and extend readme ([#60](https://github.com/googleapis/go-sql-spanner/issues/60)) ([2d64f82](https://github.com/googleapis/go-sql-spanner/commit/2d64f827825255743ff4ea631c0b0e8913ef4148))
* Remove disclaimer from README ([#93](https://github.com/googleapis/go-sql-spanner/issues/93)) ([12780e5](https://github.com/googleapis/go-sql-spanner/commit/12780e57be1cfa3df753e92e3dd6c51e06dfb070))


### Miscellaneous Chores

* Release 1.0.0 ([#123](https://github.com/googleapis/go-sql-spanner/issues/123)) ([e7e0d8a](https://github.com/googleapis/go-sql-spanner/commit/e7e0d8a66d7f60cb6a32e28c29ab28ca4d62d5a5))


# [1.1.12-alpha.1](https://github.com/hardpointlabs/invar/compare/v1.1.11...v1.1.12-alpha.1) (2027-01-02)

### Bug Fixes

* **document:** Order index keys the way docdb sorts ([51b80f8](https://github.com/hardpointlabs/invar/commit/51b80f805b3447e8040ff9df698cb97d1aab978c))
* **docdb:** Match DocumentDB on empty arrays, NaN and positions ([cf57c50](https://github.com/hardpointlabs/invar/commit/cf57c50e109467c970ff3dfa6a39b8fba00f0728))
* **docdb:** Refuse two more duplicates under unique array positions ([f059cce](https://github.com/hardpointlabs/invar/commit/f059cce21397eaece841a470e3cb19d2e9230e6e))


### Features

* **docdb:** Add update, findAndModify and find projections ([501fad8](https://github.com/hardpointlabs/invar/commit/501fad870805b819ff748d391e2ab9f19046b48d))
* **document:** Add unique and non-unique ordered indexes ([c14fe7d](https://github.com/hardpointlabs/invar/commit/c14fe7df97628c36ae994b7929d04dd0814d124c))
* **docdb:** Add createIndexes and listIndexes with unique indexes ([b647639](https://github.com/hardpointlabs/invar/commit/b6476393640b8cb21879ab430d320cc6804ca4f4))
* **docdb:** Add dropIndexes ([6e57713](https://github.com/hardpointlabs/invar/commit/6e5771387270a1f2f6e4485185c4b07257235556))
* **document:** Scan indexes within value bounds ([43708df](https://github.com/hardpointlabs/invar/commit/43708df116d68abf60aa5bb70556af9075f06f3c))
* **docdb:** Plan find over indexes, with hint and explain ([705713c](https://github.com/hardpointlabs/invar/commit/705713cc2711cc204e3093db61a083f9d2eda3f5))
* **docdb:** Plan write targets, with hint on update, delete and findAndModify ([2a84c72](https://github.com/hardpointlabs/invar/commit/2a84c72c74b14a6f67939081d290fabfd7f66e0b))
* **docdb:** Answer $or with a union of index scans ([32f2bac](https://github.com/hardpointlabs/invar/commit/32f2bacfa4181fb612253855d73aeabf9a796984))
* **docdb:** Plan an index that only provides the sort, from Axon's workload ([a0fffa1](https://github.com/hardpointlabs/invar/commit/a0fffa1538d4d75455dd4ab4a0ef242538ccfcd8))
* **kv:** Reverse range iterators ([09c8146](https://github.com/hardpointlabs/invar/commit/09c814620f13b35497d4ac7ebed2599f4221fad4))
* **docdb:** Read an index backward for a reversed sort ([90754ea](https://github.com/hardpointlabs/invar/commit/90754ea9ce998ebb7b5feba6b42bc8bb9e2a3dde))
* **document:** Insertion numbers on every record ([d47a66c](https://github.com/hardpointlabs/invar/commit/d47a66c123b05db41fcfde4ada30a84e47467a36))
* **docdb:** Aggregate and distinct ([9da3879](https://github.com/hardpointlabs/invar/commit/9da387932c74c288a872c945d5a39c5e2bcf0f15))
* **docdb:** Create and buildInfo ([113a11a](https://github.com/hardpointlabs/invar/commit/113a11a38a3b37c267eda720733451378323854e))
* **docdb:** Read dotted paths through arrays ([5c02bea](https://github.com/hardpointlabs/invar/commit/5c02bea2456ad805ffd169bd50b3daaa3055e8f8))
* **docdb:** Support $inc in update and findAndModify ([de10f3c](https://github.com/hardpointlabs/invar/commit/de10f3c3b9b12bff44d658cde7638aff83f0f3e9))
* **docdb:** Add sessions and multi-command transactions ([4d0c8dd](https://github.com/hardpointlabs/invar/commit/4d0c8dd20351c9d5a01645ff16532bdfcbf7e92e))
* **docdb:** Let clients choose durability with write concern ([c42f61a](https://github.com/hardpointlabs/invar/commit/c42f61a34dbc2a66a173f289e8638ad891ce5246))


### Rfc

* **docdb:** Draft query planning addendum to the document storage RFC ([b5e2636](https://github.com/hardpointlabs/invar/commit/b5e26361511369d11b34714697b6b875faab8408))
* **docdb:** Revise query planning addendum with decisions and landed work ([7618e57](https://github.com/hardpointlabs/invar/commit/7618e577e1959947d89cdc543a884661d0c9515d))
* **docdb:** Add hint and explain, drop the range cap, record sources ([80b6d3e](https://github.com/hardpointlabs/invar/commit/80b6d3ed4899539df75058434a7bab0b92d44b3d))
* **docdb:** Adopt DocumentDB's hint errors and explain shape ([674515a](https://github.com/hardpointlabs/invar/commit/674515a68fc162d4ae6c9f28bbda2c3ce79ce934))
* **docdb:** Fail on bad hints on writes and report COLLSCAN ([0973a62](https://github.com/hardpointlabs/invar/commit/0973a62def3891502228730c5c54a127b6816769))
* **docdb:** FindAndModify hints follow find's rules ([12bd91d](https://github.com/hardpointlabs/invar/commit/12bd91d4d6c32f3b2567f9637c9115db87cc5a66))
* **docdb:** Single-document writes take the first match in plan order ([9380c40](https://github.com/hardpointlabs/invar/commit/9380c408edc7deb7e597d366c5fe696ddc7fa148))
* **docdb:** Plan an $or as a union of index scans ([44ab37c](https://github.com/hardpointlabs/invar/commit/44ab37c3c79c9495fdd010d90becfdf062c5d738))
* **docdb:** A minimal aggregate and distinct ([b8bde17](https://github.com/hardpointlabs/invar/commit/b8bde17773657f3f9376cb0e9e078f9ffa7705ce))
* **docdb:** Record the aggregate RFC's decisions ([0f1714f](https://github.com/hardpointlabs/invar/commit/0f1714fb87495bee031fe5ac5eb6cb129dce0a40))
* **document:** Insertion numbers on records, for $first ([1bc21e6](https://github.com/hardpointlabs/invar/commit/1bc21e6e7be9dc1f26261db04b86724ce4bd768c))
* **document:** Check insertion-order durability with fail points ([4eb9101](https://github.com/hardpointlabs/invar/commit/4eb91013e9a2f0ff5216569067a7e79d9da42b64))
* **docdb:** Create and buildInfo ([dbb522e](https://github.com/hardpointlabs/invar/commit/dbb522e638ccc0b6c60df6319189925f50888002))
* **docdb:** Dotted paths through arrays ([19b6db5](https://github.com/hardpointlabs/invar/commit/19b6db5942937b44360c73c3cdf6a7eee4323916))
* **docdb:** Allow compound indexes through one array ([8f33c68](https://github.com/hardpointlabs/invar/commit/8f33c680e582ea95f92b1008b3b6ed0a5f4c0d32))
* **docdb:** Transactions over several commands ([9714bdb](https://github.com/hardpointlabs/invar/commit/9714bdb27e96a90252fe241116a858fe71b2a79b))
* **docdb:** Follow DocumentDB on empty arrays, NaN and positions ([9732b0e](https://github.com/hardpointlabs/invar/commit/9732b0ec0454a1869a4bb1dedf131e9f0ba86072))
* **docdb:** Refer to the document storage crate RFC as 0007 ([470e90a](https://github.com/hardpointlabs/invar/commit/470e90a8fd15c571d57325a2acaeeb2ad0897426))


# [1.1.11](https://github.com/hardpointlabs/invar/compare/v1.1.10...v1.1.11) (2027-01-01)

### Bug Fixes

* **kv:** Keep the block cache's capacity stable across restarts ([f2b48de](https://github.com/hardpointlabs/invar/commit/f2b48de49954442817f07f0e842e242775283527))


### Features

* Run compaction in a separate process ([d19eabf](https://github.com/hardpointlabs/invar/commit/d19eabf88b2264165d267cc8f4aa50e066978c29))


### Performance Improvements

* **kv:** Start the SlateDB compactor after the store opens ([45ed080](https://github.com/hardpointlabs/invar/commit/45ed08009797210984d67d250ec17b15d0e0f0d8))


### Rfc

* **document:** Expand unique index design ([a3b57e5](https://github.com/hardpointlabs/invar/commit/a3b57e52cbb191417c1ed4ec927be2aff88343e0))
* **document:** Set out null and missing options for unique indexes ([ac4794f](https://github.com/hardpointlabs/invar/commit/ac4794fafc42ed536fd2befb4057330f6d941aee))
* **document:** Treat null as an indexed value in unique indexes ([c846980](https://github.com/hardpointlabs/invar/commit/c8469809f446a71548e470e4180a8ea9d3d2a3e5))
* **document:** Add missing_as_null index option ([b38ec6b](https://github.com/hardpointlabs/invar/commit/b38ec6b61efa4d9c044f2406decd8ac6866e08a2))
* **document:** Structured duplicate-key and create_index results ([e6d7f95](https://github.com/hardpointlabs/invar/commit/e6d7f95d8e5ba706bf2daa6aa1f4de1b95a0e76d))
* **document:** Renumber the document storage crate to RFC 0007 ([a2c6fff](https://github.com/hardpointlabs/invar/commit/a2c6fff39e200dd564826b76c71faba75372e83b))
* **document:** Note what docdb has changed since in RFC 0007 ([a1ded6a](https://github.com/hardpointlabs/invar/commit/a1ded6a1554bbd13b3a58397af09b6313e0a0c99))


# [1.1.10](https://github.com/hardpointlabs/invar/compare/v1.1.9...v1.1.10) (2026-12-31)

### Bug Fixes

* **listener:** Set TCP_NODELAY on accepted Redis connections ([dd14b14](https://github.com/hardpointlabs/invar/commit/dd14b14969c201a45ae347ae815415845bcad405))
* **deps:** Bump serde_json to 1.0.157 for RUSTSEC-2026-0649/0650/0659 ([dda4ee3](https://github.com/hardpointlabs/invar/commit/dda4ee33fb73a69ea583449ad1a99f3d055fe665))
* **http:** Base64-encode OK status replies nested in arrays ([e63113d](https://github.com/hardpointlabs/invar/commit/e63113df06a3abb3a3ceb9deed794a3f5d9e6b9a))
* **stream:** Reject an explicit XADD ID below the last ID by comparing whole IDs ([ec8dd65](https://github.com/hardpointlabs/invar/commit/ec8dd6577b6d597a1f0a45cee3cbbd9b894a31ce))
* **stream:** Keep a stream's last generated ID when it is emptied ([7e0a9af](https://github.com/hardpointlabs/invar/commit/7e0a9afae894f0b6edb346d6b3f99ba78f0851b8))
* **stream:** Make XREVRANGE COUNT return the newest entries of the range ([7a3892e](https://github.com/hardpointlabs/invar/commit/7a3892e7afb89d1e0c51bd2fbcf75ca4e76320a6))
* **stream:** Record the first live entry after XDEL and MINID trims ([24aad3a](https://github.com/hardpointlabs/invar/commit/24aad3a3c0d7032325cf89f9ab068be3b0fb808f))
* **stream:** Accept bare stream IDs as Redis does, never panic on an ID ([f8eaa2b](https://github.com/hardpointlabs/invar/commit/f8eaa2b1db98c667813129aa89f1ef7e26623aab))
* **stream:** Drop the doubled ERR prefix from XADD's ID errors ([c33cf56](https://github.com/hardpointlabs/invar/commit/c33cf56f4573b74aaf180a774de38b967a233925))
* **stream:** Reject XSETID below the newest entry and on a missing key ([3298e35](https://github.com/hardpointlabs/invar/commit/3298e352d43a3e4227f49868c09c333d0e192b68))
* **list:** Report a missing end page instead of skipping it ([29620ec](https://github.com/hardpointlabs/invar/commit/29620ec636280f2a8cc5e800b13c27b5c4061604))
* **stream:** Reply nil to XADD NOMKSTREAM on a missing key ([4138ad4](https://github.com/hardpointlabs/invar/commit/4138ad45bbcbae01867e8c692f2db040d2b66f8c))
* **stream:** Leave max-deleted-entry-id alone when trimming ([9ff8611](https://github.com/hardpointlabs/invar/commit/9ff861140b9a039d62d742678d5a3d51d95f26a8))
* **stream:** Reject an XSETID below max-deleted-entry-id ([4cc07ab](https://github.com/hardpointlabs/invar/commit/4cc07ab27c61adc414f500b8c0550f825d98cd66))
* **stream:** Match Redis's stream errors and the order of their checks ([73d512e](https://github.com/hardpointlabs/invar/commit/73d512edf4a2301d0065ba90f7f085e073117da7))
* **stream:** Treat XRANGE and XREVRANGE COUNT 0 and negative counts as Redis does ([c259bf3](https://github.com/hardpointlabs/invar/commit/c259bf31c9c67eb14a48147da9a0505802fd959f))
* **stream:** Let XREAD COUNT 0 and negative counts mean no limit ([9a338db](https://github.com/hardpointlabs/invar/commit/9a338dbb9c8f0f5cf8880530dcde7b4b3bf8d270))
* **stream:** Leave streams without new entries out of XREAD replies ([d277882](https://github.com/hardpointlabs/invar/commit/d2778824b34ab02176ae86fafd76061fc632ab49))
* **stream:** Reply nil to XREAD from the largest possible stream ID ([e84e2e4](https://github.com/hardpointlabs/invar/commit/e84e2e4f135e638147fc124ca6f1c18ea0e69f53))
* **server:** Show HELLO SETNAME and the RESP version in CLIENT LIST ([de03fe4](https://github.com/hardpointlabs/invar/commit/de03fe4b9b87476b65b6b286fd261f8c11fc0031))
* **server:** Show the DB chosen with SELECT in CLIENT LIST ([95adafa](https://github.com/hardpointlabs/invar/commit/95adafac37dac49fd86364e14efe194f0617ed8f))
* **list:** Reject LINSERT positions other than BEFORE and AFTER ([2fb40bb](https://github.com/hardpointlabs/invar/commit/2fb40bb086671eb8580bcb07ecfc68a24110da13))
* **list:** Reply 0 to LINSERT on a missing key ([35a5204](https://github.com/hardpointlabs/invar/commit/35a520430b848e944f67cb1ccec14359b34990ed))
* **list:** Reply ERR index out of range to LSET past the list ([d95cce7](https://github.com/hardpointlabs/invar/commit/d95cce70ddcf8ff9b7227488fee8a0fa877126bb))
* **list:** Reject an LREM count of i64::MIN ([516a3b5](https://github.com/hardpointlabs/invar/commit/516a3b5f439fef50364464bc55cdbb5372a16045))
* **redis:** Delete keys whose expiry is already due ([be045ad](https://github.com/hardpointlabs/invar/commit/be045ad57912f2e8140868cbd42ef104b52dd053))
* **kv:** Keep a key live until its expiry time has passed ([849826f](https://github.com/hardpointlabs/invar/commit/849826f96f1abcc7034776f754c6627cc8f6be75))
* **redis:** Reply shapes and count semantics of ZRANDMEMBER, HRANDFIELD, SRANDMEMBER ([6bec44f](https://github.com/hardpointlabs/invar/commit/6bec44fa05a3e2dd369066bcaa73db34ec13019b))
* **list:** Check RPOPLPUSH's destination before popping the source ([de127ee](https://github.com/hardpointlabs/invar/commit/de127eef82ffdad370b12091f9cc9b0ae2be59b9))
* **exec:** Discard the whole transaction when a command fails inside EXEC ([fc4dc1d](https://github.com/hardpointlabs/invar/commit/fc4dc1d6052c6ced48f824d2036a23bc9851cbd0))
* **script:** Fail a script whose command failed after it had written ([bea341b](https://github.com/hardpointlabs/invar/commit/bea341b6ff239561da5d3cb067fdb2827897069e))
* **scripting:** Return the reply itself from redis.pcall() ([ef91a93](https://github.com/hardpointlabs/invar/commit/ef91a9341f1b50201ed3c79179225f958efeaf39))
* **stream:** Check XDEL's key before its IDs inside MULTI too ([7518feb](https://github.com/hardpointlabs/invar/commit/7518feb85aed29a41baf63bfd25176a28e2a13cc))
* **redis:** Reply WRONGTYPE from GETSET and nil from MGET for non-strings ([296dd7c](https://github.com/hardpointlabs/invar/commit/296dd7c70cd7edbd3abb7a05175b7bb3a8dc0f35))
* **zset:** Reject nan score bounds and reply ZPOPMAX highest first ([dbb86a2](https://github.com/hardpointlabs/invar/commit/dbb86a2df2c2203b063f5b6d1c5513958ab286c3))
* **redis:** Reply WRONGTYPE from hash reads and INCR/DECR on other types ([cd4f694](https://github.com/hardpointlabs/invar/commit/cd4f6944fbe44659bdef9e2b7fa381fe14ac02df))
* **zset:** Blocked BZPOPMIN no longer misses a ZADD committed around its read ([b6a22c3](https://github.com/hardpointlabs/invar/commit/b6a22c3f7135f36b33f55155ef5d1226ac166787))


### Features

* **redis:** ANALYZE command reporting a command's KV operation counts ([c040143](https://github.com/hardpointlabs/invar/commit/c0401433572f62a304ceb742b5377f006ed0d3d2))
* **kv:** Descending range iterator on both backends (RFC 0005) ([5f38537](https://github.com/hardpointlabs/invar/commit/5f3853731f057d5cba046abd1db45c803f6330b8))
* **list:** Store lists as ordered pages (RFC 0005) ([79f0ebe](https://github.com/hardpointlabs/invar/commit/79f0ebea289f996c540e8265989d96f19bfed3a2))
* **redis:** Add EXPIREAT and PEXPIREAT ([f785701](https://github.com/hardpointlabs/invar/commit/f785701750bd94e49b26959e57b4d73a03f3fc2f))
* **script:** Add SCRIPT LOAD, SCRIPT EXISTS and SCRIPT FLUSH ([7535bc4](https://github.com/hardpointlabs/invar/commit/7535bc41d011bb2250e4517de817dea93e55ddd1))
* **client:** Add CLIENT KILL and real cmd, age, idle, flags and laddr ([fdf6295](https://github.com/hardpointlabs/invar/commit/fdf6295e4949336b22e051a97f7bf628c91d2917))
* **resp:** Accept inline commands ([4f48b78](https://github.com/hardpointlabs/invar/commit/4f48b78791f58ac8003a3ea0ee3c8fb1e07c8462))


### Performance Improvements

* **script:** Cache compiled Lua scripts by SHA1 ([58396d1](https://github.com/hardpointlabs/invar/commit/58396d171dd63ba077d4caa381f3ec8a70a1f535))
* **stream:** Start stream trims and reads at the first live entry ([f743de2](https://github.com/hardpointlabs/invar/commit/f743de24a187a9a1b126f18c67ac49b9664cfd7d))
* **zset:** Read only the requested range in sorted-set range commands ([e89e562](https://github.com/hardpointlabs/invar/commit/e89e56297c25235e9e84dc0f7471f22c9594804c))
* **script:** Reuse one Lua interpreter per thread instead of building one per EVAL ([a332a71](https://github.com/hardpointlabs/invar/commit/a332a71b34c2d9252628e71d397aa3d822440cec))
* **scripting:** Run redis.call() commands without blocking a worker thread ([d631040](https://github.com/hardpointlabs/invar/commit/d6310401845ffcacf5a654ca7072e44cd22129ec))


### Rfc

* Ordered, paged storage for lists (RFC 0005) ([607c249](https://github.com/hardpointlabs/invar/commit/607c249744c8744da94c974979b71aa32ba6a37d))
* Cover SINTERCARD/ZINTERCARD and benchmarks in RFC 0005 ([95a0f0f](https://github.com/hardpointlabs/invar/commit/95a0f0f308f14922d569c34cc6de84f37456a241))
* ANALYZE command reporting a command's KV operation counts (RFC 0006) ([af2ee63](https://github.com/hardpointlabs/invar/commit/af2ee630f52be83b169118af01c341e40451e824))
* Settle RFC 0006 decisions and point RFC 0005 at ANALYZE ([4726190](https://github.com/hardpointlabs/invar/commit/472619024d43d30dde01b3a47211b65501125b19))
* List ANALYZE in COMMAND output once COMMAND exists (RFC 0006) ([5e31bea](https://github.com/hardpointlabs/invar/commit/5e31beaf7b9f4a8461b21379dea3d40d54871cc8))
* Describe the LREM prefix scan as a dropped prototype in RFC 0005 ([d7b3d01](https://github.com/hardpointlabs/invar/commit/d7b3d010e153f966714b82b55a9419066a7154d4))
* Accept RFC 0005 and record the list layout decisions ([6707e09](https://github.com/hardpointlabs/invar/commit/6707e09848a772d1f3e8dbf4b49630e7928c0a7c))
* Measured list command costs before and after the paged layout (RFC 0005) ([a969803](https://github.com/hardpointlabs/invar/commit/a9698035926a9af22b06205bce619a23e6550279))
* **0003:** Discard a /multi-exec whose command fails at execution time ([204423a](https://github.com/hardpointlabs/invar/commit/204423a3aafa09bc8e1f31b503c3db9914f7a736))


# [1.1.9](https://github.com/hardpointlabs/invar/compare/v1.1.8...v1.1.9) (2026-12-07)

### Bug Fixes

* **redis:** Support Lua 5.1's implicit vararg arg table in scripts ([0fdc05c](https://github.com/hardpointlabs/invar/commit/0fdc05c60d2c1dbd51bf948748fceea67b9700a3))


### Features

* **docdb:** Add a MongoDB wire protocol listener and the document crate ([4926506](https://github.com/hardpointlabs/invar/commit/4926506ab7dfcfefd80dd7cfb95fff7c206c9e53))
* **document:** Add collections with get, insert, delete and scan ([4a14915](https://github.com/hardpointlabs/invar/commit/4a1491567c9b1bf8be7256a7b97860b57b4ba9b6))
* **docdb:** Find, insert and delete with filters, cursors and zstd ([10df113](https://github.com/hardpointlabs/invar/commit/10df113efb6ec2c14f8ecf3d6d1b6e0ef7c33e8e))
* **docdb:** Add listDatabases, listCollections, drop, dropDatabase and find sort ([da945d7](https://github.com/hardpointlabs/invar/commit/da945d7342068ee3611da4af37b0de0d7d4fc77a))


# [1.1.8](https://github.com/hardpointlabs/invar/compare/v1.1.7...v1.1.8) (2026-12-03)

### Bug Fixes

* **redis:** Resolve method calls on strings in Lua scripts ([3471c5a](https://github.com/hardpointlabs/invar/commit/3471c5a5e64d886056cb00d2498f3440c9d620ab))
* **deps:** Depend on the hardpointlabs/piccolo fork instead of a vendored copy ([5fd7269](https://github.com/hardpointlabs/invar/commit/5fd7269be376ebb8f65290e4bfad08eeb4936fee))
* **redis:** Use piccolo's table and string.match in Lua scripts ([c36217c](https://github.com/hardpointlabs/invar/commit/c36217ccd347cbb892fb8ec028ecab87c383589a))


### Features

* **redis:** Add ZSCAN ([bce298b](https://github.com/hardpointlabs/invar/commit/bce298bcb5d1b0ea83827edb2f7a99c6dc5cbf11))


# [1.1.7](https://github.com/hardpointlabs/invar/compare/v1.1.6...v1.1.7) (2026-12-01)

### Bug Fixes

* **redis:** Close the WATCH/EXEC double-commit race ([1f75dbc](https://github.com/hardpointlabs/invar/commit/1f75dbc6b1dd5c526088e4c53b4dd5cae86792da))
* **redis:** Invalidate WATCH on writes made by Lua scripts ([f7967c7](https://github.com/hardpointlabs/invar/commit/f7967c730601dd0755b3caa2d26bec5511168000))
* **redis:** Keep WATCH after a conflicting plain command ([741bb1d](https://github.com/hardpointlabs/invar/commit/741bb1d69e5eac35c1ef11794755e6e1e6b1c4c0))


### Features

* **kv:** Add durable acknowledgements and a promotable SlateDB follower ([9c30f58](https://github.com/hardpointlabs/invar/commit/9c30f585c82e6f97df66ee09931dd1de8c760fb2))
* Handle SIGTERM, follower mode and promotion ([d072377](https://github.com/hardpointlabs/invar/commit/d0723771f20a76f422debe4af5582b1d5ad4769b))


### Rfc

* **handover:** Add RFC 0004 for writer handover during rolling updates ([d026153](https://github.com/hardpointlabs/invar/commit/d0261539a29e11f8146dffcd9d248e97818b0d41))
* **handover:** Make RFC 0004 forward-compatible with read replicas ([a8900f9](https://github.com/hardpointlabs/invar/commit/a8900f99a12d193b642e1f9c5ef5b865735ef70a))
* **handover:** Acknowledge writes durably during handover and shutdown ([3a10dd6](https://github.com/hardpointlabs/invar/commit/3a10dd6c331a768f3da4d9daa8038a15fbd7fff1))
* **handover:** Simplify RFC 0004 to follower promotion after shutdown ([10090ec](https://github.com/hardpointlabs/invar/commit/10090ec857c04a081b33901d2f07ef376483294c))
* **handover:** Resolve RFC 0004 open questions ([1799a86](https://github.com/hardpointlabs/invar/commit/1799a862904eafa1af160e78066d8ae2237c5a59))


# [1.1.6](https://github.com/hardpointlabs/invar/compare/v1.1.5...v1.1.6) (2026-11-27)

### Bug Fixes

* Avoid large Err variant in http read_body ([94b683b](https://github.com/hardpointlabs/invar/commit/94b683ba09b18708d3d57b0a6499e94ebaeb7d1d))


### Features

* **kv:** Report object store footprint as an hourly gauge ([85cfb01](https://github.com/hardpointlabs/invar/commit/85cfb0116b8efcf35aba3c83923e19801891957e))
* Add Redis-over-HTTP listener (RFC 0003, first pass) ([af3245d](https://github.com/hardpointlabs/invar/commit/af3245dd7b6c8970cc9f922ea7081be55c217de9))


### Performance Improvements

* **list:** Write only dirty nodes and load only list ends for push/pop ([84e42d5](https://github.com/hardpointlabs/invar/commit/84e42d5d5adb837145f95a74d70209bc0454e502))
* **list:** Walk lazily from the nearer end for index, range and scan ops ([af44437](https://github.com/hardpointlabs/invar/commit/af444371dc2ef7da45fcb97439333507c7b121f3))


# [1.1.5](https://github.com/hardpointlabs/invar/compare/v1.1.4...v1.1.5) (2026-11-23)

### Bug Fixes

* **deps:** Bump url to 2.5.9 for RUSTSEC-2026-0592 ([664cf6f](https://github.com/hardpointlabs/invar/commit/664cf6f15498c28270ae2d7d871f9d2df95aca1f))


### Rfc

* Upstash-compatible Redis-over-HTTP listener (draft) ([d08a4d0](https://github.com/hardpointlabs/invar/commit/d08a4d0b17fabff599f79f9d00a9d5deab88a8c0))
* Renumber Upstash HTTP RFC to 0003; account for RESP3 (RFC 0002) ([25ea6e6](https://github.com/hardpointlabs/invar/commit/25ea6e66b9b650416fa6fa789903863a48143754))


# [1.1.4](https://github.com/hardpointlabs/invar/compare/v1.1.3...v1.1.4) (2026-11-19)

# [1.1.3](https://github.com/hardpointlabs/invar/compare/v1.1.2...v1.1.3) (2026-11-19)

# [1.1.2](https://github.com/hardpointlabs/invar/compare/v1.1.1...v1.1.2) (2026-11-19)

# [1.1.1](https://github.com/hardpointlabs/invar/compare/v1.1.0...v1.1.1) (2026-11-19)

### Bug Fixes

* **listener:** RESET in subscribe mode no longer closes the connection ([0f4fa3d](https://github.com/hardpointlabs/invar/commit/0f4fa3df02e267c5a9d896a81e3065127d4722aa))
* **clippy:** Use as_chunks for constant-size chunks ([30073cb](https://github.com/hardpointlabs/invar/commit/30073cb33175ff27f9d30ce3b5aa12d98b4f04db))


### Features

* **resp:** RESP3 codec types and protocol-aware encoder (RFC 0002, step 1) ([3a96809](https://github.com/hardpointlabs/invar/commit/3a968095b8453fd9d513e8fdf01581771c7d8c82))
* **resp:** Session protocol state, HELLO 2|3 and RESET (RFC 0002, step 2) ([cb7fe24](https://github.com/hardpointlabs/invar/commit/cb7fe243796f3d162d044970af6c46b357b86f20))
* **resp:** Pairs variant for arrays of pairs that RESP2 flattens (RFC 0002) ([88cf047](https://github.com/hardpointlabs/invar/commit/88cf0474df20a176065246e82e4078ae608ce446))
* **resp:** Pub/sub push frames, PUBSUB NUMSUB map, RESP3 subscribed PING (RFC 0002, step 3) ([8a55682](https://github.com/hardpointlabs/invar/commit/8a55682c0d60695a33c4a1fcc2e3b7a0c57205d4))
* **resp:** HGETALL map, HRANDFIELD WITHVALUES pairs, set replies (RFC 0002, step 3) ([49f527e](https://github.com/hardpointlabs/invar/commit/49f527e39df11f02228d7d235fcbf2cc713d44f0))
* **resp:** Zset doubles and WITHSCORES pair replies (RFC 0002, step 3) ([ec1e775](https://github.com/hardpointlabs/invar/commit/ec1e775d0e7cdb694374a202c81d6bdfb5e5a395))
* **resp:** XREAD and XINFO STREAM maps, NestedMap variant (RFC 0002, step 3) ([2aed12f](https://github.com/hardpointlabs/invar/commit/2aed12f2d7f5f8bed3afed8557f2e1c22a52b72a))
* **resp:** Dual-protocol integration tests and enable HELLO 3 (RFC 0002, step 4) ([422cbc2](https://github.com/hardpointlabs/invar/commit/422cbc2971ff093f80f4c3b25f2c80fb99270613))


### Rfc

* RESP3 support via HELLO negotiation (RFC 0002) ([6de8ff8](https://github.com/hardpointlabs/invar/commit/6de8ff806c1a898991843191f95732268684c63a))
* Align RESP3 audit list with supported commands ([f651b66](https://github.com/hardpointlabs/invar/commit/f651b667b900c6a07f060803a8a8e0953f13f277))

# [1.1.0](https://github.com/hardpointlabs/invar/compare/v1.0.36...v1.1.0) (2026-10-14)


### Bug Fixes

* blocked XREAD no longer misses an entry committed around its read ([f92279f](https://github.com/hardpointlabs/invar/commit/f92279f399e50fe64cf5b9cd393fcddf5b43b7a0))
* make MOVE correct for compound values; DEL, RENAME, MOVE and FLUSHDB understand namespaces ([0176cd5](https://github.com/hardpointlabs/invar/commit/0176cd528119fd488f085ea8fbe3203321798d14))
* make redis_glob_match a faithful port of Redis's stringmatchlen ([cdcbf02](https://github.com/hardpointlabs/invar/commit/cdcbf0207e99611bcbe62dee0d7d290be43f2fdf))


### Features

* add the KEYS command ([5d8f86f](https://github.com/hardpointlabs/invar/commit/5d8f86ff4104a718dd94367ad3e83c5cd8f8b089))
* give new compound values a namespace of their own ([b231aeb](https://github.com/hardpointlabs/invar/commit/b231aeb1279e2b05859d137e38509f12a7a68418))
* make the write-conflict retry count configurable (--conflict-retry-count) ([8cbaf28](https://github.com/hardpointlabs/invar/commit/8cbaf282229181534f92e4dded7f658bab1b8445))
* resolve a bloom filter's page prefix from its meta entry ([0bb051a](https://github.com/hardpointlabs/invar/commit/0bb051ace68e73964f26de0a70efb1f1bf9c96b3))
* resolve a compound value's element prefix from its sentinel (hash, set) ([0dce7b3](https://github.com/hardpointlabs/invar/commit/0dce7b3bd3d0d54638f5b8fa639c3b0750103d4e))
* resolve a list's node prefix from its sentinel ([309c9de](https://github.com/hardpointlabs/invar/commit/309c9dec81a69fec300bd45c4f8fdf55d3dcb22f))
* resolve a sorted set's index prefix from its sentinel ([e8dc521](https://github.com/hardpointlabs/invar/commit/e8dc5216b6b368db7f05e3840467c03d16711313))
* resolve a stream's entry prefix from its sentinel ([62a333a](https://github.com/hardpointlabs/invar/commit/62a333a11e455f2ec962b51fac2cd0f6f9e356f8))

# [1.3.0](https://github.com/hardpointlabs/invar/compare/v1.2.0...v1.3.0) (2026-10-13)


### Bug Fixes

* make MOVE correct for compound values; DEL, RENAME, MOVE and FLUSHDB understand namespaces ([0176cd5](https://github.com/hardpointlabs/invar/commit/0176cd528119fd488f085ea8fbe3203321798d14))


### Features

* resolve a bloom filter's page prefix from its meta entry ([0bb051a](https://github.com/hardpointlabs/invar/commit/0bb051ace68e73964f26de0a70efb1f1bf9c96b3))
* resolve a compound value's element prefix from its sentinel (hash, set) ([0dce7b3](https://github.com/hardpointlabs/invar/commit/0dce7b3bd3d0d54638f5b8fa639c3b0750103d4e))
* resolve a list's node prefix from its sentinel ([309c9de](https://github.com/hardpointlabs/invar/commit/309c9dec81a69fec300bd45c4f8fdf55d3dcb22f))
* resolve a sorted set's index prefix from its sentinel ([e8dc521](https://github.com/hardpointlabs/invar/commit/e8dc5216b6b368db7f05e3840467c03d16711313))
* resolve a stream's entry prefix from its sentinel ([62a333a](https://github.com/hardpointlabs/invar/commit/62a333a11e455f2ec962b51fac2cd0f6f9e356f8))

# [1.2.0](https://github.com/hardpointlabs/invar/compare/v1.1.0...v1.2.0) (2026-10-13)


### Bug Fixes

* make redis_glob_match a faithful port of Redis's stringmatchlen ([cdcbf02](https://github.com/hardpointlabs/invar/commit/cdcbf0207e99611bcbe62dee0d7d290be43f2fdf))


### Features

* add the KEYS command ([5d8f86f](https://github.com/hardpointlabs/invar/commit/5d8f86ff4104a718dd94367ad3e83c5cd8f8b089))

# [1.1.0](https://github.com/hardpointlabs/invar/compare/v1.0.36...v1.1.0) (2026-10-13)


### Features

* make the write-conflict retry count configurable (--conflict-retry-count) ([8cbaf28](https://github.com/hardpointlabs/invar/commit/8cbaf282229181534f92e4dded7f658bab1b8445))

## [1.0.36](https://github.com/hardpointlabs/invar/compare/v1.0.35...v1.0.36) (2026-10-13)


### Bug Fixes

* support the Redis 6.2 options of ZRANGE (BYSCORE, BYLEX, REV, LIMIT) ([15c99f4](https://github.com/hardpointlabs/invar/commit/15c99f4bf11f2fdcaa0f1047955f20d16e1c6cae))

## [1.0.35](https://github.com/hardpointlabs/invar/compare/v1.0.34...v1.0.35) (2026-10-13)


### Bug Fixes

* delete list nodes when elements are removed from a list ([1873b0f](https://github.com/hardpointlabs/invar/commit/1873b0f952d236a086ca0fe1fe8f9ee0d51704ea))
* make DEL remove the internal entries of lists, streams and bloom filters ([684cfa1](https://github.com/hardpointlabs/invar/commit/684cfa1c5a1a91559fbbe9f65a42179aab1936cd))

## [1.0.34](https://github.com/hardpointlabs/invar/compare/v1.0.33...v1.0.34) (2026-10-12)


### Bug Fixes

* keep a key's TTL when a command updates its value ([d4cd74f](https://github.com/hardpointlabs/invar/commit/d4cd74f624096a71f4db68c3d640c8dd25534419))
* make Lua tonumber() match Lua 5.1 for booleans and floats ([0f4b61d](https://github.com/hardpointlabs/invar/commit/0f4b61dbeb4572da69c0296c904cc5d780220e01))
* report a transaction's own pending TTL when reading its writes back ([202b7ca](https://github.com/hardpointlabs/invar/commit/202b7ca01b6a2888ac474f9e7d02aa7acace5b3e))

## [1.0.33](https://github.com/hardpointlabs/invar/compare/v1.0.32...v1.0.33) (2026-10-10)


### Bug Fixes

* Merge pull request [#111](https://github.com/hardpointlabs/invar/issues/111) from hardpointlabs/configurable-redis-addr ([ac60123](https://github.com/hardpointlabs/invar/commit/ac601233c5cc4489e7453b3ae2f207dc0013f5d6))

## [1.0.32](https://github.com/hardpointlabs/invar/compare/v1.0.31...v1.0.32) (2026-10-10)


### Bug Fixes

* Merge pull request [#109](https://github.com/hardpointlabs/invar/issues/109) from hardpointlabs/fix/blocking-waiter-disconnect ([a91ec34](https://github.com/hardpointlabs/invar/commit/a91ec34387f3aa9897a8c19a80cae972fbefa1be))
* release blocked BZPOP*/XREAD waiters when the client disconnects ([48afc1e](https://github.com/hardpointlabs/invar/commit/48afc1e273177bc957b032b39335b1bba054e460))

## [1.0.31](https://github.com/hardpointlabs/invar/compare/v1.0.30...v1.0.31) (2026-10-09)


### Bug Fixes

* Merge pull request [#108](https://github.com/hardpointlabs/invar/issues/108) from hardpointlabs/alpha-ad ([3f709d7](https://github.com/hardpointlabs/invar/commit/3f709d7fc691454f4c8f5e6c2177eafae2ed8db8))

## [1.0.30](https://github.com/hardpointlabs/invar/compare/v1.0.29...v1.0.30) (2026-10-09)


### Bug Fixes

* Merge pull request [#107](https://github.com/hardpointlabs/invar/issues/107) from hardpointlabs/sidecar-trigger ([a96783d](https://github.com/hardpointlabs/invar/commit/a96783d938a08d2c468658a2bc37213ed9539018))

## [1.0.29](https://github.com/hardpointlabs/invar/compare/v1.0.28...v1.0.29) (2026-10-07)


### Bug Fixes

* Merge pull request [#101](https://github.com/hardpointlabs/invar/issues/101) from hardpointlabs/readiness-probes ([fe3697c](https://github.com/hardpointlabs/invar/commit/fe3697c6bdf3e3a2d4f99e7a2606f419f467b05d))

## [1.0.28](https://github.com/hardpointlabs/invar/compare/v1.0.27...v1.0.28) (2026-10-05)


### Bug Fixes

* Merge pull request [#100](https://github.com/hardpointlabs/invar/issues/100) from hardpointlabs/zig-bundle ([538db89](https://github.com/hardpointlabs/invar/commit/538db890a57567d66fbfb1ba88b95ca26c17deed))
* Merge pull request [#99](https://github.com/hardpointlabs/invar/issues/99) from hardpointlabs/watch-testing ([ccf71a9](https://github.com/hardpointlabs/invar/commit/ccf71a9b2e3a21206c754cf0ddcd5ca214a16fec))

## [1.0.27](https://github.com/hardpointlabs/invar/compare/v1.0.26...v1.0.27) (2026-09-28)


### Bug Fixes

* Merge pull request [#95](https://github.com/hardpointlabs/invar/issues/95) from hardpointlabs/cache-cli-flag ([0f65cfb](https://github.com/hardpointlabs/invar/commit/0f65cfb2131d4f7542124ba0b979c7cdbe6bf6ea))

## [1.0.26](https://github.com/hardpointlabs/invar/compare/v1.0.25...v1.0.26) (2026-09-27)


### Bug Fixes

* Merge pull request [#94](https://github.com/hardpointlabs/invar/issues/94) from hardpointlabs/cache-cli-flag ([7f1fdd1](https://github.com/hardpointlabs/invar/commit/7f1fdd1fe7dd993aaeee1293a31c15c822733821))

## [1.0.25](https://github.com/hardpointlabs/invar/compare/v1.0.24...v1.0.25) (2026-09-08)


### Bug Fixes

* Merge pull request [#81](https://github.com/hardpointlabs/invar/issues/81) from hardpointlabs/readme ([8bdca5a](https://github.com/hardpointlabs/invar/commit/8bdca5a3d16531d0a73de6305ae35d5d7f53e260))

## [1.0.24](https://github.com/hardpointlabs/invar/compare/v1.0.23...v1.0.24) (2026-09-05)


### Bug Fixes

* Merge pull request [#73](https://github.com/hardpointlabs/invar/issues/73) from hardpointlabs/cargo-set-invar ([faca3ee](https://github.com/hardpointlabs/invar/commit/faca3ee0461764573278e682197a0dde1ffbc897))

## [1.0.23](https://github.com/hardpointlabs/invar/compare/v1.0.22...v1.0.23) (2026-09-05)


### Bug Fixes

* bump invar crate version via semantic-release ([80e2761](https://github.com/hardpointlabs/invar/commit/80e27616d5b43363924e91514d1f1602fc3ae063))
* Merge pull request [#72](https://github.com/hardpointlabs/invar/issues/72) from hardpointlabs/cargo-version ([b83fd3a](https://github.com/hardpointlabs/invar/commit/b83fd3aa97ac13ff501b088064c1bdbf52dcad31))

## [1.0.22](https://github.com/hardpointlabs/invar/compare/v1.0.21...v1.0.22) (2026-09-04)


### Bug Fixes

* Merge pull request [#70](https://github.com/hardpointlabs/invar/issues/70) from hardpointlabs/repo-perms ([40d604d](https://github.com/hardpointlabs/invar/commit/40d604d849f1de0bdca7bc2203fdc66290ed6627))

## [1.0.21](https://github.com/hardpointlabs/invar/compare/v1.0.20...v1.0.21) (2026-09-04)


### Bug Fixes

* Merge pull request [#68](https://github.com/hardpointlabs/invar/issues/68) from hardpointlabs/fix-auth-and-cache ([84c9a99](https://github.com/hardpointlabs/invar/commit/84c9a9923d7f8038cc90171e1dab58853c136702))

## [1.0.20](https://github.com/hardpointlabs/invar/compare/v1.0.19...v1.0.20) (2026-09-04)


### Bug Fixes

* Merge pull request [#65](https://github.com/hardpointlabs/invar/issues/65) from hardpointlabs/publish-homebrew ([c66a8c9](https://github.com/hardpointlabs/invar/commit/c66a8c990c72e76d0ac37b226270a2982572c295))
* Merge pull request [#66](https://github.com/hardpointlabs/invar/issues/66) from hardpointlabs/bump-slate ([7bc3b54](https://github.com/hardpointlabs/invar/commit/7bc3b54a661eccf38f5bf485ac6474e489a5dc85))
* Merge pull request [#67](https://github.com/hardpointlabs/invar/issues/67) from hardpointlabs/simplify-prerelease ([2868036](https://github.com/hardpointlabs/invar/commit/28680360f03465b950facb5d86f22b75ea9a036b))

## [1.0.19](https://github.com/hardpointlabs/invar/compare/v1.0.18...v1.0.19) (2026-09-04)


### Bug Fixes

* Merge pull request [#62](https://github.com/hardpointlabs/invar/issues/62) from hardpointlabs/fix-zig ([ed6dc01](https://github.com/hardpointlabs/invar/commit/ed6dc012088cd5406c78dd4a9aa5cdf859e97bc7))

## [1.0.18](https://github.com/hardpointlabs/invar/compare/v1.0.17...v1.0.18) (2026-09-04)


### Bug Fixes

* Merge pull request [#61](https://github.com/hardpointlabs/invar/issues/61) from hardpointlabs/whitespace ([b727f94](https://github.com/hardpointlabs/invar/commit/b727f94d1c2cd324f4b960c2b11daeda7e3a0ac0))

## [1.0.17](https://github.com/hardpointlabs/invar/compare/v1.0.16...v1.0.17) (2026-09-03)


### Bug Fixes

* Merge pull request [#59](https://github.com/hardpointlabs/invar/issues/59) from hardpointlabs/update-app-token ([bc03098](https://github.com/hardpointlabs/invar/commit/bc03098c3b42959c142f6bdf186c99a61fd120ba))

## [1.0.16](https://github.com/hardpointlabs/invar/compare/v1.0.15...v1.0.16) (2026-09-03)


### Bug Fixes

* Merge pull request [#57](https://github.com/hardpointlabs/invar/issues/57) from hardpointlabs/vendor-crc-and-macos-sdk ([8391ee4](https://github.com/hardpointlabs/invar/commit/8391ee4ba1651be9f2021ecd475b96f62c90c6b2))

## [1.0.15](https://github.com/hardpointlabs/invar/compare/v1.0.14...v1.0.15) (2026-09-03)


### Bug Fixes

* Merge pull request [#53](https://github.com/hardpointlabs/invar/issues/53) from hardpointlabs/dependabot/cargo/fjall-3.1.10 ([49ed7be](https://github.com/hardpointlabs/invar/commit/49ed7be76ea79423516b32940324d895dcab4cc6))
* Merge pull request [#55](https://github.com/hardpointlabs/invar/issues/55) from hardpointlabs/app-auth ([c7c4fe0](https://github.com/hardpointlabs/invar/commit/c7c4fe0cb2dc031b196078a3d9c4d09e3d4d7ee6))

## [1.0.14](https://github.com/hardpointlabs/invar/compare/v1.0.13...v1.0.14) (2026-08-28)


### Bug Fixes

* Merge pull request [#49](https://github.com/hardpointlabs/invar/issues/49) from hardpointlabs/default-path ([c5a19ae](https://github.com/hardpointlabs/invar/commit/c5a19ae9dd09b4c36c53bfb59b4d69225b66ba5a))

## [1.0.13](https://github.com/hardpointlabs/invar/compare/v1.0.12...v1.0.13) (2026-08-27)


### Bug Fixes

* Merge pull request [#47](https://github.com/hardpointlabs/invar/issues/47) from hardpointlabs/sbom ([84b56ca](https://github.com/hardpointlabs/invar/commit/84b56ca843acb3bddd0ef8fcaac2beb28caa3f0f))

## [1.0.12](https://github.com/hardpointlabs/invar/compare/v1.0.11...v1.0.12) (2026-08-27)


### Bug Fixes

* Merge pull request [#44](https://github.com/hardpointlabs/invar/issues/44) from hardpointlabs/check-audit ([78fa101](https://github.com/hardpointlabs/invar/commit/78fa101c7f84bf9d7320b60376e5e7f9d49eb80e))

## [1.0.11](https://github.com/hardpointlabs/invar/compare/v1.0.10...v1.0.11) (2026-08-25)


### Bug Fixes

* update compatibility table, allow linker_messages ([32abc56](https://github.com/hardpointlabs/invar/commit/32abc56f4fd5f7a87b97c5e72511a42eef0af3ad))

## [1.0.10](https://github.com/hardpointlabs/invar/compare/v1.0.9...v1.0.10) (2026-08-25)


### Bug Fixes

* ignore intermediate zig cache state ([afdf95e](https://github.com/hardpointlabs/invar/commit/afdf95ef58df45c37fd18cdce544a47ec75f3a62))

## [1.0.9](https://github.com/hardpointlabs/invar/compare/v1.0.8...v1.0.9) (2026-08-25)


### Bug Fixes

* doc updates, redis/tokio lifecycle management, lib upgrades ([130b01e](https://github.com/hardpointlabs/invar/commit/130b01eaa036f7135c3729a078cacd9e2380d9fb))

## [1.0.8](https://github.com/hardpointlabs/invar/compare/v1.0.7...v1.0.8) (2026-08-20)


### Bug Fixes

* bump setip-zig action ([8ce16cf](https://github.com/hardpointlabs/invar/commit/8ce16cf39b5a09e078ed90f92a2c7422ef2bc771))

## [1.0.7](https://github.com/hardpointlabs/invar/compare/v1.0.6...v1.0.7) (2026-08-20)


### Bug Fixes

* update Goreleaser config ([b429eb3](https://github.com/hardpointlabs/invar/commit/b429eb3bfc302526662ee74f3b57a7a6af19c3a8))

## [1.0.6](https://github.com/hardpointlabs/invar/compare/v1.0.5...v1.0.6) (2026-08-12)


### Bug Fixes

* release initial SlateDB integration ([cc87d11](https://github.com/hardpointlabs/invar/commit/cc87d11b7ef40d0ab7e54f55759ecff785ffc821))

## [1.0.5](https://github.com/hardpointlabs/invar/compare/v1.0.4...v1.0.5) (2026-06-16)


### Bug Fixes

* implement LOLWUT, TIME, fix shutdown blocking on metrics reporting ([841a3da](https://github.com/hardpointlabs/invar/commit/841a3da1c3364c98e23abd585814df6776e88558))

## [1.0.4](https://github.com/hardpointlabs/invar/compare/v1.0.3...v1.0.4) (2026-06-16)


### Bug Fixes

* implement SAVE as badgerdb sync ([2ed3fb3](https://github.com/hardpointlabs/invar/commit/2ed3fb3da31f5d50f4dc4ede4d37d6f9a56d618e))

## [1.0.3](https://github.com/hardpointlabs/invar/compare/v1.0.2...v1.0.3) (2026-06-11)


### Bug Fixes

* explicitly specify GITHUB_TOKEN for goreleaser ([55a0ffa](https://github.com/hardpointlabs/invar/commit/55a0ffa1824ef94cdeb12f1be2e982656ca58743))

## [1.0.2](https://github.com/hardpointlabs/invar/compare/v1.0.1...v1.0.2) (2026-06-11)


### Bug Fixes

* consolidate token refs ([cf4f854](https://github.com/hardpointlabs/invar/commit/cf4f854e53dc018c2a38ac0afb4cd777ad694d7c))
* rewrite git url before invoking semantic release ([efab5bf](https://github.com/hardpointlabs/invar/commit/efab5bfc9d2901924e7c08981d660d44a2139d4d))
* whitespace ([7cc9bbb](https://github.com/hardpointlabs/invar/commit/7cc9bbbbb374341d66715dc7bba01b179eb1911c))

## [1.0.1](https://github.com/hardpointlabs/invar/compare/v1.0.0...v1.0.1) (2026-06-11)


### Bug Fixes

* whitespace ([07303ee](https://github.com/hardpointlabs/invar/commit/07303ee77f5652b1daf5df1cb304cadd7fed5108))

# 1.0.0 (2026-06-11)


### Bug Fixes

* only release container images for now ([cfe0a6c](https://github.com/hardpointlabs/invar/commit/cfe0a6c454aa91ca7917de72629161497b14d426))

# Changelog

# Feature Playbook: Mega Mech Boss AI, Airdrop Clarity & Publish (`neon-fps-pro.html`)

- [x] 1. Trace the affected subsystem. (`spawnWave`, `spawnBoss`, `moveEnemySteered`, `enemyCanSeePlayer`, `fireEnemyShot`, `updateEnemyAI`, `openPerkSelection`, `updateAirdrops` in `neon-fps-pro.html`.)
- [x] 2. `architect` for the shape. (Dedicated `findOpenBossSpawn()` + `updateBossAI()` with `BOSS_LEAP` jump-jet arc + ground-pound shockwave slam, twin alternating arm cannons, indirect predictive 4-missile mortar volley, Phase 2 aggressive sweeping laser, crate crushing, and floating 3D world-space airdrop labels + 2-line bottom cards.)
- [x] 3. Throughput checkpoint:
  - [x] **Blocking first steps.** Lock outdoor clearance check (`ceil >= 5.2m`, radius `1.15m`), Boss leap state fields, twin-cannon fire cadence, floating 3D airdrop tags, and `verify-boss-ai.mjs` assertions.
  - [x] **Independent workstreams.** Single file `neon-fps-pro.html`.
  - [x] **Shared mutable state.** One `GameState`; sequential surgical edits.
  - [x] **Smallest safe decomposition.** Boss open-spawn + AI overhaul, then airdrop 3D world-space label clarity, then Chrome verification across all 9 maps, then `here.now` deploy.
- [x] 4. Implement Boss AI & Open-Spawn overhaul + Airdrop Clarity on `neon-fps-pro.html`.
- [x] 5. Verify in headless Chrome across all 9 maps (`ALL_BOSS_AI_AND_9MAP_SPAWN_CHECKS_PASSED`, 0 console errors, visual inspection of leap, Phase 2 sweeping laser, and 3D airdrop labels).
- [x] 6. Publish to `https://neon-fps-pro.apps.here.now/` (workspace `apps`, slug `divine-canvas-ejm4`).

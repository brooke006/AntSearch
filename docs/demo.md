
## Daniel: intro and overview

- The problem: search 200 TESS stars for planets using volunteer computers that can be slow, crash, or give wrong answers.
- **Split:** we cut it into five parts, one file each: the search on one star (`pipeline.py`), handing out work (`coordinator.py`), doing the work (`worker.py`), choosing who gets it (`scheduler.py`), and trusting the answer (`validation.py`).
- **Split:** show the big-picture diagram in [architecture.md](architecture.md). Each part is tested on its own, so we could build them in parallel.
- **Network:** workers pull work over HTTP. A worker only makes outgoing requests, so a laptop behind home Wi-Fi can join without opening a port.
- **Code:** the worker loop in [worker.py](../src/antsearch/worker.py): `register`, `request_task`, `execute`, `report_result`, with `send_heartbeats` on a background thread.
- **Network:** it runs on one laptop with `make up`, or across machines with `make coordinator` and `make worker` over the same network or Tailscale.
- Live: Run `python -m antsearch.pipeline` (generates `output/folded_transit.png` about WASP-18 for Matthew's part of the presentation).
- Live: `curl localhost:8000/workers` to show the workers online, then `make submit STARS=10` and hand over while it runs.

## Jessi: coordinator

- **Code:** This is [coordinator.py](../src/antsearch/coordinator.py). It's a FastAPI service that hands out work and keeps track of every worker and task. Workers talk to it through four endpoints:
    - [register](../src/antsearch/coordinator.py#L250-L275): a worker joins and is marked online.
    - [heartbeat](../src/antsearch/coordinator.py#L276-L284): the worker checks in on a timer to show it's still alive.
    - [request_task](../src/antsearch/coordinator.py#L379-L400): the worker asks for work and gets a task or "nothing right now."
    - [submit_result](../src/antsearch/coordinator.py#L478-L535): the worker sends its answer back.
- **Algorithms:** Everything the coordinator needs to remember (the task queue, each worker's status, and each task's results) is stored in Redis instead of inside the program. So if the coordinator restarts mid-run, nothing is lost.
- **Algorithms:** [choose_task](../src/antsearch/coordinator.py#L339-L378) uses a Redis WATCH/MULTI transaction, so two workers asking at the same moment never get the same task. If anything changes before it commits, it retries.
- **Network:** [mark_offline](../src/antsearch/coordinator.py#L165-L198): a worker that misses heartbeats for 30 seconds is marked offline, and its tasks go back to the front of the queue.
- **Algorithms:** real volunteer computers can be slow, drop out or give wrong answers, which our demo simulates with Daniel's two machines. So every star runs on two different workers, and [record_result](../src/antsearch/coordinator.py#L423-L477) calls the validator to compare them. 
- **Algorithms:** This is the [validator](../src/antsearch/validation.py#L70-L87). If two answers match within 1%, the result is accepted.If they disagree, the star goes to a third worker to break the tie, and the worker that gets outvoted is flagged.
- **Handoff:** the coordinator decides whether a worker gets a task. Brooke will show how the scheduler decides which worker.

## Brooke: scheduler

- **Split:** every scheduler in [scheduler.py](../src/antsearch/scheduler.py) has the same two methods, `assign` and `on_result`, so the coordinator doesn't care which one is running.
- **Algorithms:** four baselines to compare against: first-come, round-robin, random, and greedy, which always picks the worker with the lowest average task time.
- **Algorithms:** the ant scheduler, in `AntScheduler.probabilities`: each worker's weight is `pheromone ** alpha * speed ** beta`, and one is drawn at random by weight.
- **Code:** why random and not "always the best": a slower worker still gets tried now and then, so we notice if it speeds up.
- **Algorithms:** `AntScheduler.on_result`: after every task all pheromone fades (evaporation), then a good run adds some back, more if it was faster than typical.
- **Code:** failed, late and outvoted results earn nothing, and time is measured on the coordinator's clock, so a worker can't cheat by reporting false timings.
- **Code:** levels are kept between 0.2 and 1. The ceiling stops one worker from taking everything, and the floor keeps a punished worker in the running.
- **Algorithms:** the pheromone table in [pheromone.py](../src/antsearch/pheromone.py) is a Redis hash of worker to level for each task type, and `add` is atomic so two deposits at once both count.

## Matthew: lightkurve and BLS star math

- A planet crossing its star blocks a little light, so the star's brightness dips at a regular interval. We look for that repeating dip.
- **Code:** `download_light_curve` in [pipeline.py](../src/antsearch/pipeline.py) fetches the star's TESS 2-minute brightness data from NASA's MAST archive with lightkurve, and caches it on disk.
- **Network:** downloads are retried 3 times with a growing wait, and a star with no data is reported as an error, not retried forever.
- **Algorithms:** `flatten` removes the star's own slow brightness changes with a 30-hour sliding window, so only short dips are left.
- **Algorithms:** `run_bls` is Box Least Squares. It tries every period from 0.5 to 15 days and six transit durations, fits a box-shaped dip for each, and keeps the strongest.
- **Code:** `search` does this twice. The first pass finds the transits, then we flatten again with them masked so the filter doesn't erase the dip.
- **Algorithms:** `noise` measures scatter with the median absolute deviation, which outliers don't throw off, and SNR is the signal's power over that scatter.
- **Split:** `run_task` wraps all of it into one function that takes a star name and returns a small dictionary, which is all a worker needs to know.
- Live: Show `output/folded_transit.png` (generated by Daniel's `python -m antsearch.pipeline` run) and the recovered period for WASP-18 b against the known 0.94145 days.

## Estefania: reports and experiments

- **Algorithms:** the coordinator appends one JSON line per event to a run log. `compute` in [metrics.py](../src/antsearch/metrics.py) replays those events to get completion time, throughput and wasted work.

- Show the charts in [figures/full-run/](figures/full-run/): all 200 stars on 32 workers across two computers (20 fast and 2 slow containers on the Mac, 10 on the slower Ubuntu box), every star checked by two workers.
- Both schedulers got the same answers: 189 stars succeeded and 11 had no data at NASA, with 82 of 100 known planets recovered either way.
- Mean turnaround was a tie: 180 s per star for round-robin and 177 s for ant. With all 200 stars queued at once every worker is busy, so whoever finishes takes the next star and the scheduler has little to choose.
- Round-robin finished the whole run in 339 s and ant in 450 s. The gap is one star: ant had settled 198 stars by 342 s, then the last one went to the two slow workers, the only idle ones left, and they took three minutes each.
- Ant did move work off the weaker machines: the Ubuntu box got 38 runs against 50 under round-robin.
- Where ant wins is when there are spare workers to pick from. With 6 fast and 6 slow simulated workers, a 3-star batch took 2 to 3 s under ant and 9 to 10 s under round-robin, because round-robin deals the runs out in turn and ant sends them to the fast six.
- **Code:** [recall.py](../src/antsearch/recall.py) checks our answers against the catalogue. On all 200 stars we recovered 82 of 100 known planets, and 82 of the 89 within the period range we search ([planet-recall.md](planet-recall.md)).
- **Algorithms:** [sweep.py](../src/antsearch/sweep.py) simulated 4,080 runs to choose the ant settings. Beta, the weight on speed, matters most; alpha and evaporation barely change the result ([parameter-sweep.md](parameter-sweep.md)).
- Close: `make test` covers each part on its own, and CI runs it on every push. Then questions.

---

## Maths and references (Q&A notes)

Quick reference for questions on where each formula lives in the code and which paper it comes from. Refs [1]-[10] are from our proposal/code ([issue_6_references.md](issue_6_references.md)); the rest are the original papers behind the standard methods we used.

### Scheduler (Brooke)

| Topic | What we do | Code | Ref |
|---|---|---|---|
| Ant selection rule | worker weight is `pheromone^alpha * speed^beta`, normalized over idle workers (alpha=1, beta=4) | [`AntScheduler.probabilities`](../src/antsearch/scheduler.py#L246) | [1] Eq. 4 |
| Evaporation & deposit | scale all levels by `(1 - 0.2)`, then good runs add `0.2 * typical_time / run_time` | [`AntScheduler.on_result`](../src/antsearch/scheduler.py#L274), [`evaporate`](../src/antsearch/pheromone.py#L102), [`add`](../src/antsearch/pheromone.py#L73) | [1] Eqs. 1, 3; [2] |
| Floor and ceiling | clamp levels to `[0.2, 1.0]` so one worker doesn't monopolize tasks or get starved out | [`AntScheduler.on_result`](../src/antsearch/scheduler.py#L274) | [3] |
| Bad results | failed, late, and outvoted runs deposit 0 | [`AntScheduler.on_result`](../src/antsearch/scheduler.py#L274) | [4] |
| Speed estimate | EMA: `estimate += 0.3 * (new_time - estimate)` | [`AntScheduler.on_result`](../src/antsearch/scheduler.py#L274), [`GreedyScheduler.on_result`](../src/antsearch/scheduler.py#L146) | [11] |
| Parameter tuning | 4,080 simulated runs | [sweep.py](../src/antsearch/sweep.py), [parameter-sweep.md](parameter-sweep.md) | [5] |

Differences from the papers:
- Pheromone tracks workers per task type rather than graph edges (closer to [4] than Dorigo's TSP setup).
- Heuristic term is `1 / estimated_time` instead of `1 / distance`.
- We don't deposit pheromone if a worker's result gets outvoted, not just when it crashes.

### Planet search (Matthew)

| Topic | What we do | Code | Ref |
|---|---|---|---|
| Box Least Squares | grid search over period and duration, fitting a box-shaped transit dip | [`run_bls`](../src/antsearch/pipeline.py#L119) | [6], [8] |
| Flattening | 30-hour sliding-window smooth divided out of the flux | [`flatten`](../src/antsearch/pipeline.py#L108) | [7], [12] |
| Noise estimate | `1.4826 * median(\|flux - median\|)` (MAD scaled to match Gaussian std dev) | [`noise`](../src/antsearch/pipeline.py#L99) | [13] |
| Signal-to-noise | BLS power / noise; threshold is 7.1 | [`run_task`](../src/antsearch/pipeline.py#L61), [`MIN_SNR`](../src/antsearch/recall.py#L21) | [14] |
| Phase folding | `((time - t0 + P/2) mod P) - P/2` | [`phase`](../src/antsearch/pipeline.py#L144) | [6] |

### Distributed systems (Jessi, Daniel)

| Topic | What we do | Code | Ref |
|---|---|---|---|
| Replication & quorum | accept when 2 results match within 1%, max 3 runs per star | [`decide`](../src/antsearch/validation.py#L70) | [9] |
| Exponential backoff | `2 * 2^(attempt - 1)` seconds between download retries | [`download_light_curve`](../src/antsearch/pipeline.py#L158) | [15] |
| Optimistic concurrency | read, pick task, commit only if Redis keys didn't change; otherwise retry | [`choose_task`](../src/antsearch/coordinator.py#L339) | [16], Redis WATCH/MULTI |

### References

1. Dorigo, M., Maniezzo, V. & Colorni, A. (1996). Ant System: optimization by a colony of cooperating agents. *IEEE Transactions on Systems, Man, and Cybernetics, Part B*, 26(1), 29-41.
2. Dorigo, M. & Gambardella, L. M. (1997). Ant Colony System: a cooperative learning approach to the traveling salesman problem. *IEEE Transactions on Evolutionary Computation*, 1(1), 53-66.
3. Stützle, T. & Hoos, H. H. (2000). MAX-MIN Ant System. *Future Generation Computer Systems*, 16(8), 889-914.
4. Huang, W., Deng, Z. & Wen, P. (2009). Trust-based ant colony optimization for grid resource scheduling. *Third International Conference on Genetic and Evolutionary Computing*, 288-292.
5. Tawfeek, M. A., El-Sisi, A., Keshk, A. E. & Torkey, F. A. (2013). Cloud task scheduling based on ant colony optimization. *8th International Conference on Computer Engineering & Systems*, 64-69.
6. Kovács, G., Zucker, S. & Mazeh, T. (2002). A box-fitting algorithm in the search for periodic transits. *Astronomy & Astrophysics*, 391, 369-377.
7. Lightkurve Collaboration (2018). Lightkurve: Kepler and TESS time series analysis in Python. Astrophysics Source Code Library, ascl:1812.013.
8. Astropy Collaboration (2022). The Astropy Project: sustaining and growing a community-oriented open-source project. *The Astrophysical Journal*, 935, 167.
9. Anderson, D. P. (2004). BOINC: a system for public-resource computing and storage. *Fifth IEEE/ACM International Workshop on Grid Computing*, 4-10.
10. Ricker, G. R. et al. (2015). Transiting Exoplanet Survey Satellite (TESS). *Journal of Astronomical Telescopes, Instruments, and Systems*, 1(1), 014003.
11. Jacobson, V. (1988). Congestion avoidance and control. *ACM SIGCOMM '88*, 314-329.
12. Savitzky, A. & Golay, M. J. E. (1964). Smoothing and differentiation of data by simplified least squares procedures. *Analytical Chemistry*, 36(8), 1627-1639.
13. Hampel, F. R. (1974). The influence curve and its role in robust estimation. *Journal of the American Statistical Association*, 69(346), 383-393.
14. Jenkins, J. M., Caldwell, D. A. & Borucki, W. J. (2002). Some tests to establish confidence in planets discovered by transit photometry. *The Astrophysical Journal*, 564, 495-507.
15. Metcalfe, R. M. & Boggs, D. R. (1976). Ethernet: distributed packet switching for local computer networks. *Communications of the ACM*, 19(7), 395-404.
16. Kung, H. T. & Robinson, J. T. (1981). On optimistic methods for concurrency control. *ACM Transactions on Database Systems*, 6(2), 213-226.


## Daniel: intro and overview

- [Tess video](https://youtu.be/Q4KjvPIbgMI?t=56)
- [Main reference paper](https://ieeexplore.ieee.org/stamp/stamp.jsp?tp=&arnumber=484436)
- The problem: search 200 TESS stars for planets using volunteer computers that can be slow, crash, or give wrong answers.
- **Split:** five parts, one file each: search one star (`pipeline.py`), hand out work (`coordinator.py`), do the work (`worker.py`), choose who gets it (`scheduler.py`), trust the answer (`validation.py`). Show the diagram in [architecture.md](architecture.md).
- **Network:** workers pull work over HTTP. A worker only makes outgoing requests, so a laptop behind home Wi-Fi can join without opening a port.
- **Code:** the worker loop is [`run_tasks`](../src/antsearch/worker.py#L206): [`request_task`](../src/antsearch/worker.py#L155), [`execute`](../src/antsearch/worker.py#L171), [`report_result`](../src/antsearch/worker.py#L180), repeat.
- **Code:** [`send_heartbeats`](../src/antsearch/worker.py#L138) runs on a background thread, so a worker busy on a long star still looks alive.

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

## Brooke: scheduler

- **Split:** The [parent scheduler](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L16-L29) is the template for the rest. Every scheduler has to have two methods. A worker requests work, and the coordinator calls `assign`, which returns the task or None, meaning check back later. Once the star is settled, the coordinator calls `on_result` to tell the scheduler how the run went.
- **Algorithms:** We have four baselines to compare against. [First-come](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L32-L42) gives the task to whoever asks. [Round-robin](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L45-L83) takes turns. [Random](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L86-L112) picks anyone. [Greedy](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L125-L158) always picks the fastest, but it ignores reliability.
- **Algorithms:** Now our main star, the [ant scheduler](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L176-L184). Real ants leave scent on good trails, other ants follow the strongest scent, and it fades over time. Each worker gets a pheromone score, its track record, combined with its speed.
- **Algorithms:** In [`probabilities`](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L246-L259), each worker's weight is pheromone to the alpha times speed to the beta. By default alpha is 1 and beta is 4, so speed counts most. Each weight divided by the total is that worker's chance.
- **Code:** [`random.choices`](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L238) rolls the dice. Fast, reliable workers get better odds, but slower ones still get a chance, so the scheduler can notice if they've sped up.
- **Algorithms:** After each run, [`on_result`](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/scheduler.py#L299-L310) fades every score by 20%. A crash, an outvoted answer, or a run over 3 times the typical time gets nothing. A good run earns pheromone back, more if it was faster than typical.
- **Code:** Scores stay between a [floor of 0.2](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/pheromone.py#L114) and a [cap of 1](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/pheromone.py#L83), so no worker is shut out and no one worker takes over.
- **Algorithms:** The scores live in Redis, one table per [task type](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/pheromone.py#L23-L27), so they survive a coordinator restart, and the [transaction in `add`](https://github.com/brooke006/AntSearch/blob/main/src/antsearch/pheromone.py#L81-L88) retries so two rewards don't overwrite each other.
- **Handoff:** That's how we choose a worker. Matthew will show what the worker does with the star's data.

## Matthew: lightkurve and BLS star math

- A planet crossing its star blocks a little light, so the star's brightness dips at a regular interval. We look for that repeating dip.
- **Code:** [`download_light_curve`](../src/antsearch/pipeline.py#L152-L198) fetches the star's TESS 2-minute brightness data from NASA's MAST archive with lightkurve, and caches it on disk.
- **Network:** downloads are retried 3 times with a growing wait, and a star with no data is reported as an error, not retried forever.
- **Algorithms:** [`flatten`](../src/antsearch/pipeline.py#L102-L110) removes the star's own slow brightness changes with a 30-hour sliding window, so only short dips are left.
- **Algorithms:** [`run_bls`](../src/antsearch/pipeline.py#L113-L135) is Box Least Squares. It tries every period from 0.5 to 15 days and six transit durations, fits a box-shaped dip for each, and keeps the strongest.
- **Code:** [`search`](../src/antsearch/pipeline.py#L80-L90) does this twice. The first pass finds the transits, then we flatten again with them masked so the filter doesn't erase the dip.
- **Algorithms:** [`noise`](../src/antsearch/pipeline.py#L93-L96) measures scatter with the median absolute deviation, which outliers don't throw off, and SNR is the signal's power over that scatter.
- **Split:** [`run_task`](../src/antsearch/pipeline.py#L55-L77) wraps all of it into one function that takes a star name and returns a small dictionary, which is all a worker needs to know.
- **Reference:** Much of the code and logic in [pipeline.py](../src/antsearch/pipeline.py) is based on a tutorial provided in the [Lightkurve documentation](https://lightkurve.github.io/lightkurve/index.html): https://lightkurve.github.io/lightkurve/tutorials/3-science-examples/exoplanets-identifying-transiting-planet-signals.html
- Live: Show `output/folded_transit.png` (generated by Daniel's `python -m antsearch.pipeline` run) and the recovered period for WASP-18 b against the known 0.94145 days.
- **Handoff (Optional):** So that wraps up our implementation of light curve and BLS star math processing in [pipeline.py](../src/antsearch/pipeline.py). For our last section, we can take a look at reporting and experiment running.

## Daniel: reports and experiments

- **Algorithms:** the coordinator appends one JSON line per event to a run log. [`compute`](../src/antsearch/metrics.py#L27) replays those events to get completion time, throughput and wasted work.
- Show the charts in [figures/full-run/](figures/full-run/): all 200 stars on 32 workers across two computers, every star checked by two workers.
- Both schedulers got the same answers, and mean turnaround was a tie: 180 s per star for round-robin, 177 s for ant. With every worker busy, the scheduler has little to choose.
- Round-robin finished in 339 s and ant in 450 s. The gap is one star: ant had settled 198 by 342 s, then the last one went to the two slow workers, the only idle ones left.
- Where ant wins is with spare workers: on 6 fast and 6 slow simulated workers, a 3-star batch took 2 to 3 s under ant and 9 to 10 s under round-robin.
- **Code:** [`compute`](../src/antsearch/recall.py#L59) in recall.py checks our answers against the catalogue: 82 of 100 known planets recovered, and 82 of the 89 within the period range we search ([planet-recall.md](planet-recall.md)).
- **Algorithms:** [`simulate`](../src/antsearch/sweep.py#L138) ran 4,080 simulated runs to choose the ant settings. Beta, the weight on speed, matters most ([parameter-sweep.md](parameter-sweep.md)).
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

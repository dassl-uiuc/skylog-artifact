# The paper's CDF data

Percentile tables (`Percentile,LatencyMs`, percentiles 1-99) behind the paper's latency
figures. `artifact/plots/fig07.py`, `fig08.py` and `fig10.py` plot your reproduced
distributions next to these and print both sets of numbers. Without a cluster,
`artifact/plots/plot_all.sh --paper-only` draws these three figures from this data alone.

| file | figure |
|---|---|
| `fig07_08/order/e2elatency_distribution_cloud1.csv` | Fig 7, SkyLog (CIEL) home reader |
| `fig07_08/order/e2elatency_distribution_cloud2.csv` | Fig 7 SkyLog mirror reader; Fig 8(a) SkyLog; Fig 10 SkyLog local-disk bar (mean) |
| `fig07_08/order/e2elatency_distribution_cloud3.csv` | Fig 8(b) SkyLog, after the move |
| `fig07_08/data/e2elatency_distribution_cloud{1,2,3}.csv` | the same for the MM baseline |
| `fig10/corfu_local/e2elatency_distribution_cloud3.csv` | Fig 10 MC-Corfu local-disk bar (mean) |
| `fig10/object_store/corfu/e2elatency_distribution_cloud3.csv` | Fig 10 MC-Corfu object-store bar (not reproduced; percentiles 1-98) |
| `fig10/object_store/ciel/e2elatency_distribution_cloud3.csv` | Fig 10 SkyLog object-store bar (not reproduced) |

The throughput-over-time figures (Fig 9, 11, 12, 13) are compared visually with the paper:
the artifact draws the reproduced figure and prints its key numbers (downtime, stall
length, catch-up time); `README.md` lists what the paper reports for each.

# kuberay-benchrunner

This is a small test harness to submit scripts to RayClusters running on
Kubernetes and collect aggregate data, and to easily replicate the same tests
with different Ray images.

This example runs ten jobs against a RayCluster defined in
`ray-cluster-template.yaml` with the Ray 2.49.1 container image substituted in.

The script under test is from
[rayturbo-benchmarks](https://github.com/anyscale/rayturbo-benchmarks).


```
kuberay-benchrunner \
    -templ ray-cluster-template.yaml \
    --image rayproject/ray:2.49.1 \
    -script test_preprocessor.py \
    -flags="--enable_hash_shuffle --sf=100" \
    -n 10 -o test.csv
```

The tool currently depends on
[multikuberay](https://github.com/spencer-p/multikuberay) to manage port
forwarding for remote ray clusters.

Full help text:

```
Usage of kuberay-benchrunner:
  -flags string
    	flags to pass to script
  -image string
    	ray image to use to create cluster (default "ray:latest")
  -leak
    	leave raycluster running after completion
  -n int
    	runs to attempt (default 10)
  -o string
    	file to write results to (default "results.csv")
  -script string
    	script to submit to ray cluster
  -templ string
    	ray cluster template to use (default "raycluster.yaml")
```

Goal: establishing an internal request acceptance logic
based on the combination of Vegas and Gradient2 approaches

**1st change**: in SemaphoreBulkhead I made the permission 
decrease non-blocking by using reducePermits() method.
It makes possible dynamically change the limits and still
process incoming requests.

*thoughts on lim:* since we do not know if workers share the resources or not,
we cannot set the min limit to the # of workers, since it could potentially
jeopardize the latency of the request processing. hence, min = 1

*how it works:* client calls decSupplier.get() and this activates 
the permission and execution grant mechanisms

***TODO:*** 
we have three *latencies (min, hist, cur)* whereas the cur consists of 
*time waiting for permission PT* and *operational time OT*. Based on this we create 
logic which would control increase and decrease of the limits. Besides,
we should consider the *rejection rate* (how many reqs don't get the permission)
and *throughput* (how many reqs were executed in a timeframe)

as exec time can change, min can become outdated when the exec time increases. probe decreasing 
concurrency and if not helps make MIN = OT


***ADD ADJUSTMENT MECHANISM TO MIN_SAMPLES***
***why latSnap volatile?***
***ggf. delete references to H, P and C***

Why it broke: under a burst the platform runs several instances of recordVisit in parallel, and each one has its
own `visits` variable. getVisits is a different function, so it runs on different instances again, and their
counter is always 0. Instances can also disappear at any moment (scale to zero, redeploy), and their memory goes
with them.

Fix: keep shared truth in a managed service outside the instance. `kv.incr` is atomic, so two instances can never
receive the same number. On AWS you'd use DynamoDB (an atomic `ADD` update) or ElastiCache/Redis (`INCR`).

Rule of thumb: function instances are **stateless**. Memory is only good for things that may be lost
(see the next level).

Back to the talk
- Slide 11, automatic scaling: the burst made the platform start extra instances by itself. You never asked for them.
- Slide 15 listed "processes that keep complex state in memory" as a less natural fit. Now you know why.

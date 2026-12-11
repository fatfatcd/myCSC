# Model upgrade integration test

From the repository root, install `adapter/requirements.txt` in a virtual environment, then run `python -m integration.model_upgrade` (without `-O`). Docker must be available. The script starts its own PostgreSQL 16 and Nacos 3.3.1 containers on loopback ports. It creates random credentials, does not accept an external DSN or Nacos endpoint, and removes the containers, volumes and network on exit.

The test runs the adapter regression suite, then calls the WSGI service over HTTP. It verifies Nacos-created roles in the shared database, rejection of anonymous and non-admin callers, model creation and update, a CAS write by the job executor, readback of the exact category, exclusion of another category in the same group, final job status and non-destructive 501 responses for unsupported deletes.

First run `mvn -f model-plugin/pom.xml clean verify`. The fixture mounts the resulting shaded JAR, enables the validation plugin and gives it a separate read-only PostgreSQL role. After the model update it checks that an obsolete document returns `data:false`, the old value remains readable, and the worker can publish using the new model. This verifies live rule activation on one node, not multi-node rollouts or subscriber callbacks.

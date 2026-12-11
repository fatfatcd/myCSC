# Model upgrade integration test

From the repository root, install `adapter/requirements.txt` in a virtual environment, then run `python -m integration.model_upgrade` (without `-O`). Docker must be available. The script starts its own PostgreSQL 16 and Nacos 3.3.1 containers on loopback ports. It creates random credentials, does not accept an external DSN or Nacos endpoint, and removes the containers, volumes and network on exit.

The test runs the adapter regression suite, then calls the WSGI service over HTTP. It verifies Nacos-created roles in the shared database, rejection of anonymous and non-admin callers, model creation and update, a CAS write by the job executor, readback of the exact category, exclusion of another category in the same group, final job status and non-destructive 501 responses for unsupported deletes.

This is a single-node test without the CSC validation plugin or subscription clients. Passing does not certify automatic rule activation, multi-node rollouts, or subscriber callbacks.

.PHONY: test test-postgresql build-test-image

# Tests run in Docker. Select some of them with: make test TESTS=tests/test_store.py
TESTS ?= tests
PYTEST_ARGS ?= -q
IMAGE ?= pyservicelib-test

ifneq ($(strip $(DEPENDENCY_PROXY_DIR)),)
DEPENDENCY_DOCKER_REGISTRY ?= localhost:18083
PIP_INDEX_URL ?= http://host.docker.internal:18081/repository/pypi-proxy/simple
PIP_TRUSTED_HOST ?= host.docker.internal
endif
DEPENDENCY_DOCKER_REGISTRY ?= docker.io
PIP_INDEX_URL ?= https://pypi.org/simple

test: build-test-image
	docker run --rm $(IMAGE) $(PYTEST_ARGS) $(TESTS)

build-test-image:
	docker build --add-host host.docker.internal:host-gateway \
		--build-arg "DEPENDENCY_DOCKER_REGISTRY=$(DEPENDENCY_DOCKER_REGISTRY)" \
		--build-arg "PIP_INDEX_URL=$(PIP_INDEX_URL)" \
		--build-arg "PIP_TRUSTED_HOST=$(PIP_TRUSTED_HOST)" \
		-f Dockerfile.test -t $(IMAGE) .

# Storage adapters against a disposable PostgreSQL. The server and its network
# belong to this run and are removed when it ends.
POSTGRES_IMAGE ?= $(DEPENDENCY_DOCKER_REGISTRY)/library/postgres:16.4-bookworm
POSTGRES_TESTS ?= tests/test_transaction_postgresql.py tests/test_query_sqlalchemy.py

test-postgresql: build-test-image
	@run=pyservicelib-postgresql-$$$$; \
	trap 'docker rm -f $$run >/dev/null 2>&1; docker network rm $$run >/dev/null 2>&1' EXIT; \
	docker network create $$run >/dev/null && \
	docker run -d --name $$run --network $$run -e POSTGRES_PASSWORD=test "$(POSTGRES_IMAGE)" >/dev/null && \
	for attempt in $$(seq 60); do \
		docker exec $$run pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break; sleep 1; \
	done && \
	docker run --rm --network $$run \
		-e "SA_QUERY_TEST_POSTGRES_DSN=postgresql+asyncpg://postgres:test@$$run:5432/postgres" \
		$(IMAGE) $(PYTEST_ARGS) $(POSTGRES_TESTS)

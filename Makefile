.PHONY: test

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

test:
	docker build --add-host host.docker.internal:host-gateway \
		--build-arg "DEPENDENCY_DOCKER_REGISTRY=$(DEPENDENCY_DOCKER_REGISTRY)" \
		--build-arg "PIP_INDEX_URL=$(PIP_INDEX_URL)" \
		--build-arg "PIP_TRUSTED_HOST=$(PIP_TRUSTED_HOST)" \
		-f Dockerfile.test -t $(IMAGE) .
	docker run --rm $(IMAGE) $(PYTEST_ARGS) $(TESTS)

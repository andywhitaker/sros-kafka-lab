TOPO := sros-kafka.clab.yml
LICENSE := $(HOME)/licenses/srsim26.lic
KAFKA_BIN := /opt/kafka/bin
KAFKA_BOOTSTRAP := kafka:29092
GNMIC_BIN := /app/gnmic
GNMI_TARGET := sros1:57400
GNMI_USER := admin
GNMI_PASS := NokiaSros1!
FLAP_PORT_PATH := /configure/port[port-id=1/1/c1/1]/admin-state
TOPIC ?=
FLAGS ?=

.DEFAULT_GOAL := help
.PHONY: help up down status topics consume ui logs flap-down flap-up

define require_container
	@docker inspect -f '{{.State.Running}}' $(1) 2>/dev/null | grep -qx true || { \
		echo "ERROR: container '$(1)' is not running. Start the lab with 'make up'." >&2; \
		exit 1; \
	}
endef

help:
	@echo "Nokia SR OS to Kafka Streaming Telemetry Lab"
	@echo ""
	@echo "Targets:"
	@echo "  make up          Verify SR-SIM license and deploy the lab topology"
	@echo "  make down        Destroy the lab topology and clean up runtime state"
	@echo "  make status      Show Containerlab nodes and Kafka topics"
	@echo "  make topics      List Kafka topics and current partition offsets"
	@echo "  make consume     Tail Kafka telemetry (optional: TOPIC=sros.bgp-state FLAGS='--from-beginning')"
	@echo "  make ui          Print the Kafbat Kafka UI URL"
	@echo "  make logs        Follow gNMIc collector logs"
	@echo "  make flap-down   Disable port 1/1/c1/1 on sros1 via gNMI to trigger port and BGP events"
	@echo "  make flap-up     Re-enable port 1/1/c1/1 on sros1 via gNMI to restore link and BGP"

up:
	@if [ ! -f "$(LICENSE)" ]; then \
		echo "ERROR: SR-SIM license file not found at $(LICENSE)" >&2; \
		echo "Place your valid Nokia SR-SIM license at $(LICENSE) and retry." >&2; \
		exit 1; \
	fi
	sudo containerlab deploy -t $(TOPO) --reconfigure

down:
	sudo containerlab destroy -t $(TOPO) --cleanup

status:
	sudo containerlab inspect -t $(TOPO)
	@echo ""
	@echo "Kafka topics:"
	@docker exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server $(KAFKA_BOOTSTRAP) --list --exclude-internal 2>/dev/null || \
		echo "(kafka broker not reachable yet)"

topics:
	$(call require_container,kafka)
	@echo "=== Topics ==="
	@docker exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server $(KAFKA_BOOTSTRAP) --list --exclude-internal
	@echo ""
	@echo "=== Partition Offsets (topic:partition:offset) ==="
	@docker exec kafka $(KAFKA_BIN)/kafka-get-offsets.sh --bootstrap-server $(KAFKA_BOOTSTRAP) --exclude-internal-topics 2>/dev/null || echo "(no topics yet)"

consume:
	./scripts/consume.sh $(TOPIC) $(FLAGS)

ui:
	@echo "http://localhost:8080"

logs:
	$(call require_container,gnmic)
	docker logs -f gnmic

flap-down:
	$(call require_container,gnmic)
	@echo "Setting sros1 $(FLAP_PORT_PATH) = disable (via gNMI Set)..."
	@docker exec gnmic $(GNMIC_BIN) \
		-a $(GNMI_TARGET) -u $(GNMI_USER) -p '$(GNMI_PASS)' --insecure -e json_ietf \
		set --update-path '$(FLAP_PORT_PATH)' --update-value 'disable'

flap-up:
	$(call require_container,gnmic)
	@echo "Setting sros1 $(FLAP_PORT_PATH) = enable (via gNMI Set)..."
	@docker exec gnmic $(GNMIC_BIN) \
		-a $(GNMI_TARGET) -u $(GNMI_USER) -p '$(GNMI_PASS)' --insecure -e json_ietf \
		set --update-path '$(FLAP_PORT_PATH)' --update-value 'enable'

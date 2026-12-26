# ADR-001: Modular monolith

**Status:** Accepted

**Context:** Atlas needs strong transactional guarantees across booking state, events and idempotency records, and a small operational footprint.

**Decision:** Single deployable Python application with domain, application, infrastructure and API layers and inward dependencies.

**Consequences:** One database transaction can span all state changes. Module boundaries are enforced by convention and tests, not the network. Extracting services later is possible along layer boundaries but is not planned.

#!/usr/bin/env python3
"""Unit tests for scripts/check-required-env.py (offline, stdlib; the sibling
services are never read except through synthetic sources in a temp dir)."""
import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("required_env", Path(__file__).with_name("check-required-env.py"))
cre = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cre)

ROOT = Path(__file__).resolve().parents[1]


def declarations(*sources):
    """Declarations of a synthetic service: sources are (path, text) pairs."""
    files = {path: cre.strip_comments(text) for path, text in sources}
    cmd = next((Path(p).parts[1] for p, _ in sources if p.startswith("cmd/")), "api")
    return cre.analyse_service(files, cmd)


def sorted_declarations(*sources):
    """[(sorted names, condition)] of a synthetic service, in source order."""
    return [(sorted(d.names), d.condition) for d in declarations(*sources)]


def names_of(*sources):
    return sorted({n for d in declarations(*sources) for n in d.names})


class LiteralSites(unittest.TestCase):
    def test_errors_new_literal_names_the_variable(self):
        got = declarations(("cmd/api/config.go", 'func load() error {\n\treturn errors.New("DATABASE_URL is required: real Postgres")\n}'))
        self.assertEqual([(d.names, d.condition) for d in got], [(["DATABASE_URL"], None)])
        self.assertTrue(got[0].where.endswith("cmd/api/config.go:2"), got[0].where)

    def test_const_concatenated_with_the_message(self):
        got = declarations(("cmd/api/packview.go", 'const packViewGroupEnv = "PACK_VIEW_CONSUMER_GROUP"\n\nfunc w() error {\n\treturn errors.New(packViewGroupEnv + " is required: the pack-level consumer is always on")\n}'))
        self.assertEqual([d.names for d in got], [["PACK_VIEW_CONSUMER_GROUP"]])

    def test_const_through_fmt_errorf_and_a_package_selector(self):
        got = declarations(
            ("cmd/api/config.go", 'import "example.com/svc/internal/adapters/outbound/postgres"\n\nfunc load() error {\n\treturn fmt.Errorf("%s is required: the Postgres URL", postgres.EnvDatabaseURL)\n}'),
            ("internal/adapters/outbound/postgres/migrate.go", 'package postgres\n\nconst EnvDatabaseURL = "DATABASE_URL"'),
            ("internal/adapters/analytics/postgres/config.go", 'package postgres\n\nconst EnvDatabaseURL = "ANALYTICS_DATABASE_URL"'))
        self.assertEqual([d.names for d in got], [["DATABASE_URL"]])

    def test_comments_are_not_declarations(self):
        got = declarations(("cmd/api/main.go", '// DATABASE_URL is required somewhere else\n// KAFKA_BROKERS is required too\nfunc main() {}'))
        self.assertEqual(got, [])

    def test_non_env_messages_are_ignored(self):
        got = declarations(("cmd/api/config.go", 'func load() error {\n\treturn errors.New("a Postgres pool is required")\n}'))
        self.assertEqual(got, [])

    def test_line_number_of_the_site(self):
        got = declarations(("cmd/api/config.go", 'package main\n\nfunc load() error {\n\tif x == "" {\n\t\treturn errors.New("DATABASE_URL is required")\n\t}\n\treturn nil\n}'))
        self.assertTrue(got[0].where.endswith(":5"), got[0].where)


class RangeSites(unittest.TestCase):
    def test_range_over_a_package_level_string_slice(self):
        got = sorted_declarations(("cmd/api/config.go", '''var consumerGroupEnvs = []string{
	"PRODUCT_CLASSIFICATION_CONSUMER_GROUP",
	"ORDER_LINES_CONSUMER_GROUP",
	"MANIFEST_CONSUMER_GROUP",
}

func load() error {
	for _, name := range consumerGroupEnvs {
		if os.Getenv(name) == "" {
			return fmt.Errorf("%s is required: the consumers run on the shared broker", name)
		}
	}
	return nil
}'''))
        self.assertEqual([n for n, _ in got], [["MANIFEST_CONSUMER_GROUP", "ORDER_LINES_CONSUMER_GROUP", "PRODUCT_CLASSIFICATION_CONSUMER_GROUP"]])

    def test_range_variable_shadows_a_local_assignment_in_another_file(self):
        # mcp/tracing.go assigns `name = "unknown"` inside a function; the loop variable `name` is not that.
        got = sorted_declarations(("cmd/api/config.go", '''var consumerGroupEnvs = []string{"A_CONSUMER_GROUP", "B_CONSUMER_GROUP"}

func load() error {
\tfor _, name := range consumerGroupEnvs {
\t\tif os.Getenv(name) == "" {
\t\t\treturn fmt.Errorf("%s is required: the consumers run on the shared broker", name)
\t\t}
\t}
\treturn nil
}'''), ("internal/adapters/inbound/mcp/tracing.go", '''func label(n string) string {
\tname := n
\tif name == "" {
\t\tname = "unknown"
\t}
\treturn name
}'''))
        self.assertEqual([n for n, _ in got], [["A_CONSUMER_GROUP", "B_CONSUMER_GROUP"]])

    def test_range_over_a_slice_of_consts(self):
        got = sorted_declarations(("cmd/api/runtime.go", '''const (
	envLaborGroup   = "LABOR_CAPACITY_CONSUMER_GROUP"
	envProcessFlow  = "PROCESS_FLOW_CONSUMER_GROUP"
)

var consumerGroupEnvs = []string{envLaborGroup, envProcessFlow}

func load() error {
	for _, name := range consumerGroupEnvs {
		if env(name) == "" {
			return fmt.Errorf("%s is required: the consumer always runs", name)
		}
	}
	return nil
}'''))
        self.assertEqual([n for n, _ in got], [["LABOR_CAPACITY_CONSUMER_GROUP", "PROCESS_FLOW_CONSUMER_GROUP"]])

    def test_range_variable_concatenated_without_spaces(self):
        got = sorted_declarations(("cmd/api/config.go", '''var groupVars = []string{"FULFILLMENT_CONSUMER_GROUP", "YARD_CONSUMER_GROUP"}

func load() error {
	for _, key := range groupVars {
		if v := getenv(key); v == "" {
			problems = append(problems, errors.New(key+" is required: consumer groups come from the environment"))
		}
	}
	return nil
}'''))
        self.assertEqual([n for n, _ in got], [["FULFILLMENT_CONSUMER_GROUP", "YARD_CONSUMER_GROUP"]])

    def test_positional_struct_literal_fields(self):
        got = sorted_declarations(("cmd/inventory/config.go", '''func load() error {
	for _, g := range []struct {
		env string
		dst *string
	}{
		{"TRANSFER_ALLOCATION_CONSUMER_GROUP", &cfg.transferConsumerGroup},
		{"TASK_COMPLETED_CONSUMER_GROUP", &cfg.taskCompletedConsumerGroup},
	} {
		if v := strings.TrimSpace(get(g.env)); v == "" {
			return fmt.Errorf("%s is required: the consumer always runs", g.env)
		}
	}
	return nil
}'''))
        self.assertEqual([n for n, _ in got], [["TASK_COMPLETED_CONSUMER_GROUP", "TRANSFER_ALLOCATION_CONSUMER_GROUP"]])

    def test_keyed_struct_literal_fields_over_several_lines(self):
        got = sorted_declarations(("cmd/api/config.go", '''const (
	envDockGroup      = "DOCK_SCHEDULING_CONSUMER_GROUP"
	envInboundRecvGrp = "INBOUND_RECEIVING_CONSUMER_GROUP"
)

func load() error {
	for _, g := range []struct {
		env, what string
		dst       *string
	}{
		{env: envDockGroup, what: "the dock-scheduling consumer", dst: &cfg.dockGroup},
		{env: envInboundRecvGrp, what: "the inbound-receiving consumer", dst: &cfg.inboundGroup},
	} {
		if *g.dst == "" {
			problems = append(problems, fmt.Errorf("%s is required: the consumer group of %s", g.env, g.what))
		}
	}
	return nil
}'''))
        self.assertEqual(got, [(["DOCK_SCHEDULING_CONSUMER_GROUP", "INBOUND_RECEIVING_CONSUMER_GROUP"], None)])

    def test_joined_slice_of_literals_appended_in_the_loop(self):
        got = declarations(("cmd/netfulfil/config.go", '''func load() error {
	var missing []string
	if cfg.baseURL == "" {
		missing = append(missing, "NETWORK_BASE_URL")
	}
	if cfg.vendorID == "" {
		missing = append(missing, "NETWORK_VENDOR_ID")
	}
	if len(missing) > 0 {
		return fmt.Errorf("NETWORK_MODE=live requires %s to be set", strings.Join(missing, " and "))
	}
	return nil
}'''))
        self.assertEqual([(sorted(d.names), d.condition) for d in got], [(["NETWORK_BASE_URL", "NETWORK_VENDOR_ID"], ("value", "NETWORK_MODE", "live"))])

    def test_joined_slice_of_range_fields(self):
        got = declarations(("internal/adapters/inbound/kafka/groups.go", '''const (
	EnvYardGroup = "YARD_CONSUMER_GROUP"
	EnvCptGroup  = "CPT_CONSUMER_GROUP"
)

var ErrNoConsumerGroup = errors.New("kafka: consumer group is empty")

func GroupsFromEnv(getenv func(string) string) (Groups, error) {
	g := Groups{Yard: getenv(EnvYardGroup), Cpt: getenv(EnvCptGroup)}
	var missing []string
	for _, f := range []struct{ env, value string }{
		{EnvYardGroup, g.Yard}, {EnvCptGroup, g.Cpt},
	} {
		if f.value == "" {
			missing = append(missing, f.env)
		}
	}
	if len(missing) > 0 {
		return Groups{}, fmt.Errorf("%w: set %s", ErrNoConsumerGroup, strings.Join(missing, ", "))
	}
	return g, nil
}'''))
        self.assertEqual([sorted(d.names) for d in got], [["CPT_CONSUMER_GROUP", "YARD_CONSUMER_GROUP"]])

    def test_helper_parameter_followed_to_its_callers(self):
        got = declarations(("cmd/api/returns_poller.go", '''func load() error {
	if !cfg.enabled {
		return cfg, nil
	}
	if cfg.baseURL == "" {
		return cfg, errRequiredEnv("NETWORK_RETURNS_BASE_URL", "the poller is enabled")
	}
	return cfg, errRequiredEnv("NETWORK_RETURNS_VENDOR_ID", "the vendor")
}

func errRequiredEnv(name, why string) error {
	return fmt.Errorf("%s is required: %s", name, why)
}'''))
        self.assertEqual([sorted(d.names) for d in got], [["NETWORK_RETURNS_BASE_URL", "NETWORK_RETURNS_VENDOR_ID"]])

    def test_mode_and_group_pair_literals(self):
        got = declarations(("cmd/api/wire_kafka.go", '''func consumerSpecs() []consumerSpec {
	return []consumerSpec{
		{"DEMAND_MODE", "DEMAND_CONSUMER_GROUP", func() {}},
		{"PRODUCT_MODE", "PRODUCT_CONSUMER_GROUP", func() {}},
	}
}'''))
        self.assertEqual(sorted(names_of(("cmd/api/wire_kafka.go", '''func consumerEnvs() []config.ConsumerEnv {
	return []config.ConsumerEnv{{ModeEnv: "DEMAND_MODE", GroupEnv: "DEMAND_CONSUMER_GROUP"}}
}'''))), ["DEMAND_CONSUMER_GROUP"])
        self.assertEqual(sorted(n for d in got for n in d.names), ["DEMAND_CONSUMER_GROUP", "PRODUCT_CONSUMER_GROUP"])


class ConditionalSites(unittest.TestCase):
    def test_mode_gated_group_through_fmt_verbs(self):
        got = declarations(("cmd/api/outbound_shipping.go", '''const (
	outboundShippingModeEnv  = "OUTBOUND_SHIPPING_CONSUMER_MODE"
	outboundShippingGroupEnv = "OUTBOUND_SHIPPING_CONSUMER_GROUP"
)

func parse() error {
	if strings.TrimSpace(in.groupID) == "" {
		return fmt.Errorf("%w: %s=kafka requires %s (a stable consumer group id; there is no default)",
			errOutboundShippingConfig, outboundShippingModeEnv, outboundShippingGroupEnv)
	}
	return nil
}'''))
        self.assertEqual([(d.names, d.condition) for d in got], [(["OUTBOUND_SHIPPING_CONSUMER_GROUP"], ("value", "OUTBOUND_SHIPPING_CONSUMER_MODE", "kafka"))])

    def test_literal_gate_in_errors_new(self):
        got = declarations(("cmd/api/kafka.go", 'var errKafkaPublisherNeedsBrokers = errors.New("EVENT_PUBLISHER=kafka requires KAFKA_BROKERS: there is no default broker list")'))
        self.assertEqual([(d.names, d.condition) for d in got], [(["KAFKA_BROKERS"], ("value", "EVENT_PUBLISHER", "kafka"))])

    def test_required_when_another_variable_is_set(self):
        got = declarations(("cmd/x/wire_kafka.go", '''const (
	envPackLevelGroup = "PACK_LEVEL_CONSUMER_GROUP"
	envKafkaBrokers   = "KAFKA_BROKERS"
)

func wire() error {
	if os.Getenv(envPackLevelGroup) == "" {
		return fmt.Errorf("%s is required when %s is set (ADR 0017): no default group id is safe", envPackLevelGroup, envKafkaBrokers)
	}
	return nil
}'''))
        self.assertEqual([(d.names, d.condition) for d in got], [(["PACK_LEVEL_CONSUMER_GROUP"], ("set", "KAFKA_BROKERS"))])

    def test_literal_required_when_another_variable_has_a_value(self):
        # fulfillment-execution cmd/execution (2026-12-15): a mode-gated base URL and group,
        # written as a literal and through fmt.Errorf. Read unconditionally they were false GAPs.
        got = declarations(("cmd/execution/config_transport.go", '''const modeEnv = "MATERIAL_FLOW_CONTROL_MODE"

func check(raw string) error {
	if raw == "" {
		return errors.New("MATERIAL_FLOW_CONTROL_BASE_URL is required when MATERIAL_FLOW_CONTROL_MODE=http")
	}
	return fmt.Errorf("%s is required when %s=http: a stable group id", "MATERIAL_FLOW_CONTROL_CONSUMER_GROUP", modeEnv)
}'''))
        self.assertEqual(sorted((d.names, d.condition) for d in got), [
            (["MATERIAL_FLOW_CONTROL_BASE_URL"], ("value", "MATERIAL_FLOW_CONTROL_MODE", "http")),
            (["MATERIAL_FLOW_CONTROL_CONSUMER_GROUP"], ("value", "MATERIAL_FLOW_CONTROL_MODE", "http")),
        ])

    def test_requires_a_value_of_another_variable(self):
        got = declarations(("cmd/api/release_confirmation.go", '''const releaseConfirmationModeEnv = "RELEASE_CONFIRMATION_MODE"

func parse() error {
	return fmt.Errorf("%w: %s=kafka requires EVENT_PUBLISHER=kafka (without it nothing reaches Kafka)", errConfig, releaseConfirmationModeEnv)
}'''))
        d = got[0]
        self.assertEqual((d.names, d.condition, d.expected), (["EVENT_PUBLISHER"], ("value", "RELEASE_CONFIRMATION_MODE", "kafka"), "kafka"))

    def test_unset_it_or_set_kafka_is_not_a_declaration(self):
        got = declarations(("cmd/api/replenishment.go", '''const replenishmentModeKafka = "kafka"

func validate() error {
	return fmt.Errorf("%s=%s is not supported: this context runs on real Kafka; unset it or set %s", modeEnv, mode, replenishmentModeKafka)
}'''))
        self.assertEqual([d for d in got if d.condition is None and d.names], [])


class UnreadableSites(unittest.TestCase):
    def test_an_unknown_expression_is_reported_never_skipped(self):
        got = declarations(("cmd/api/config.go", 'func load() error {\n\treturn errors.New(required())\n}'))
        self.assertEqual(got, [])
        got = declarations(("cmd/api/config.go", 'func load() error {\n\treturn fmt.Errorf("%s is required", required())\n}'))
        self.assertEqual((got[0].names, got[0].condition[:2]), ([], ("unresolved", "unsupported expression 'required()'")))

    def test_a_range_over_a_parameter_is_a_known_blind_spot(self):
        got = declarations(("internal/config/runtime.go", '''func LoadRuntime(env func(string) string, specs []ConsumerEnv) error {
	for _, spec := range specs {
		if env(spec.GroupEnv) == "" {
			return fmt.Errorf("%s is required: the %s consumer always runs on real Kafka", spec.GroupEnv, spec.ModeEnv)
		}
	}
	return nil
}'''))
        self.assertEqual((got[0].names, got[0].condition[0], got[0].condition[2]), ([], "unresolved", True))


class Classification(unittest.TestCase):
    def decl(self, names, condition=None, expected=None):
        return cre.Declaration(names, condition, "cmd/api/config.go:1", expected)

    def test_unconditional_and_unset_is_a_gap(self):
        gaps, checked, notes, unreadable = cre.classify([self.decl(["A_X"])], "bin", "svc", "api", {})
        self.assertEqual((gaps, checked, notes, unreadable), (["  GAP   bin (svc cmd/api): A_X is required (cmd/api/config.go:1) but the harness never sets it"], set(), [], []))

    def test_empty_value_is_a_gap(self):
        gaps, checked, _, _ = cre.classify([self.decl(["A_X"])], "bin", "svc", "api", {"A_X": ""})
        self.assertEqual((len(gaps), checked), (1, set()))

    def test_condition_off_is_a_note_not_a_gap(self):
        gaps, checked, notes, unreadable = cre.classify([self.decl(["A_X"], ("value", "A_MODE", "kafka"))], "bin", "svc", "api", {})
        self.assertEqual((gaps, checked, unreadable), ([], set(), []))
        self.assertEqual(notes, ["  off   bin: A_X only with A_MODE=kafka (cmd/api/config.go:1)"])

    def test_condition_on_makes_it_a_gap(self):
        gaps, _, _, _ = cre.classify([self.decl(["A_X"], ("value", "A_MODE", "kafka"))], "bin", "svc", "api", {"A_MODE": "kafka"})
        self.assertEqual(len(gaps), 1)
        gaps, checked, _, _ = cre.classify([self.decl(["A_X"], ("value", "A_MODE", "kafka"))], "bin", "svc", "api", {"A_MODE": "kafka", "A_X": "g"})
        self.assertEqual((gaps, checked), ([], {"A_X"}))

    def test_expected_value_is_checked_once_the_gate_is_on(self):
        gaps, _, _, _ = cre.classify([self.decl(["A_Y"], ("value", "A_MODE", "kafka"), expected="kafka")], "bin", "svc", "api", {"A_MODE": "kafka", "A_Y": "log"})
        self.assertIn("never sets it to kafka", gaps[0])

    def test_unreadable_fails_but_a_blind_spot_only_notes(self):
        gaps, _, notes, unreadable = cre.classify([self.decl([], ("unresolved", "why", False))], "bin", "svc", "api", {})
        self.assertEqual((gaps, notes, len(unreadable)), ([], [], 1))
        gaps, _, notes, unreadable = cre.classify([self.decl([], ("unresolved", "why", True))], "bin", "svc", "api", {})
        self.assertEqual((gaps, len(notes), unreadable), ([], 1, []))

    def test_a_code_conditional_counts_only_with_its_flag(self):
        gaps, _, notes, _ = cre.classify([self.decl(["NETWORK_RETURNS_BASE_URL"])], "returns", "returns-processing", "api", {})
        self.assertEqual((gaps, len(notes)), ([], 1))
        gaps, _, _, _ = cre.classify([self.decl(["NETWORK_RETURNS_BASE_URL"])], "returns", "returns-processing", "api", {"NETWORK_RETURNS_POLLER_ENABLED": "true"})
        self.assertEqual(len(gaps), 1)


class HarnessRegistry(unittest.TestCase):
    def test_start_blocks_read_the_real_registry(self):
        services = cre.harness_services(ROOT)
        binaries = [b for b, _, _, _ in services]
        self.assertEqual(len(binaries), 39)
        self.assertIn("exceptions", binaries)
        self.assertIn("workforce-scheduling", binaries)
        self.assertIn("equipment-management", binaries)
        self.assertIn("planning", binaries)
        self.assertIn("yard-relay", binaries)
        self.assertIn("workforce-mcp", binaries)
        exceptions = next(env for b, _, _, env in services if b == "exceptions")
        self.assertRegex(exceptions["HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP"], r"^exception-management-held-stock-e2e-\d+-\d+$")
        planning = next(env for b, _, _, env in services if b == "planning")
        self.assertTrue(planning["PROCESS_FLOW_CONSUMER_GROUP"].startswith("warehouse-planning-process-flows-e2e-"))
        self.assertTrue(planning["SCHEDULED_SHIFT_CONSUMER_GROUP"].startswith("warehouse-planning-scheduled-shifts-e2e-"))
        wes_mcp = next(env for b, _, _, env in services if b == "wes-mcp")
        self.assertEqual(wes_mcp["KAFKA_BROKERS"], "localhost:9092")
        repo, cmd = next((repo, cmd) for b, repo, cmd, _ in services if b == "nip")
        self.assertEqual((repo.name, cmd), ("network-inventory-planning", "network-inventory-planning"))

    def test_start_blocks_expand_values_and_blank_undefined_variables(self):
        text = 'up_x() {\n  start_service x "${BIN_DIR}/x" \\\n    HTTP_ADDR=":${X_PORT}" \\\n    NEW_GROUP="${X_NEW_GROUP}" \\\n    LOG_LEVEL=info\n  wait_for_http "x"\n}\n'
        self.assertEqual(cre.start_blocks(text), [("x", {"HTTP_ADDR": '":${X_PORT}"', "NEW_GROUP": '"${X_NEW_GROUP}"', "LOG_LEVEL": "info"})])
        env = cre.start_blocks(text + '  start_service_in y "${Y_REPO}" "${BIN_DIR}/y" \\\n    DATABASE_URL="${Y_DB}" \\\n    LOG_LEVEL=info\n')
        self.assertEqual([b for b, _ in env], ["x", "y"])
        self.assertEqual(cre.expand('"${X_PORT}"', {"X_PORT": "1"}), "1")
        self.assertEqual(cre.expand('"${X_MISSING}"', {}), "")
        self.assertEqual(cre.expand("LOG_LEVEL=info".split("=", 1)[1], {}), "info")

    def test_build_map_reads_build_one_lines(self):
        builds = cre.build_map('build_one process-path           "${PROCESS_PATH_REPO}" pathmgmt\nbuild_one nip           "${NIP_REPO}"           network-inventory-planning\nbuild_one yard-relay "${YARD_REPO}" relay\n')
        self.assertEqual(builds["nip"], ("NIP_REPO", "network-inventory-planning"))
        self.assertEqual(builds["yard-relay"], ("YARD_REPO", "relay"))

    def test_list_repos_is_every_sibling_the_registry_needs(self):
        repos = cre.list_repos(ROOT)
        self.assertEqual(len(repos), 31)
        self.assertIn("workforce-scheduling", repos)
        self.assertIn("exception-management", repos)
        self.assertIn("equipment-management", repos)
        self.assertIn("warehouse-ops-agent", repos)


class EndToEnd(unittest.TestCase):
    HARNESS = {
        "env.sh": 'REPOS_ROOT="${REPOS_ROOT:-%s}"\nSVC_REPO="${REPOS_ROOT}/svc"\nE2E_CONSUMER_GROUP_SUFFIX="${E2E_CONSUMER_GROUP_SUFFIX:-e2e-$$-$(date +%%s)}"\nSVC_DB_URL="postgres://svc@localhost:1/svc"\nSVC_FACTS_CONSUMER_GROUP="svc-facts-${E2E_CONSUMER_GROUP_SUFFIX}"\n',
        "scripts/services.sh": 'up_svc() {\n  log "starting svc"\n  start_service svc "${BIN_DIR}/svc" \\\n    DATABASE_URL="${SVC_DB_URL}" \\\n    KAFKA_BROKERS="${KAFKA_BROKERS}" \\\n    FACTS_CONSUMER_GROUP="${SVC_FACTS_CONSUMER_GROUP}" \\\n    LOG_LEVEL=info\n  wait_for_http "x"\n}\n',
        "scripts/03-up-services.sh": "set -euo pipefail\nsource scripts/lib.sh\nup_svc\n",
        "scripts/01-build.sh": 'build_one svc "${SVC_REPO}" api\n',
    }
    SERVICE = '''package main

var consumerGroupEnvs = []string{"FACTS_CONSUMER_GROUP", "HELD_CONSUMER_GROUP"}

func loadBootConfig() error {
	for _, name := range consumerGroupEnvs {
		if os.Getenv(name) == "" {
			return fmt.Errorf("%s is required: the consumers of this context run on real Kafka", name)
		}
	}
	return nil
}
'''

    def harness(self, root, service_text):
        (root / "scripts").mkdir(parents=True)
        for name, text in self.HARNESS.items():
            (root / name).write_text(text % root if "%s" in text and name == "env.sh" else text)
        (root / "svc/cmd/api").mkdir(parents=True)
        (root / "svc/cmd/api/config.go").write_text(service_text)

    def audit_of(self, root):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = cre.audit(root, None, out)
        return status, out.getvalue()

    def test_a_missing_group_is_red_and_the_fixed_harness_is_green(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.harness(root, self.SERVICE)
            status, report = self.audit_of(root)
            self.assertEqual(status, 1)
            self.assertIn("GAP   svc (svc cmd/api): HELD_CONSUMER_GROUP is required (cmd/api/config.go:8) but the harness never sets it", report)
            self.assertIn("required-env: 1 gap(s), 0 unreadable declaration site(s)", report)
            env = (root / "env.sh").read_text() + 'SVC_HELD_CONSUMER_GROUP="svc-held-${E2E_CONSUMER_GROUP_SUFFIX}"\n'
            (root / "env.sh").write_text(env)
            services = (root / "scripts/services.sh").read_text().replace('    LOG_LEVEL=info', '    HELD_CONSUMER_GROUP="${SVC_HELD_CONSUMER_GROUP}" \\\n    LOG_LEVEL=info')
            (root / "scripts/services.sh").write_text(services)
            status, report = self.audit_of(root)
            self.assertEqual(status, 0, report)
            self.assertIn("OK   svc", report)
            self.assertIn("required-env: 0 gap(s)", report)

    def test_an_unreadable_site_fails_the_audit(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.harness(root, self.SERVICE.replace('var consumerGroupEnvs = []string{"FACTS_CONSUMER_GROUP", "HELD_CONSUMER_GROUP"}', "") + "\nvar consumerGroupEnvs = groups()\n")
            status, report = self.audit_of(root)
            self.assertEqual(status, 1)
            self.assertIn("UNREADABLE svc: cmd/api/config.go", report)
            self.assertIn("required-env: 0 gap(s), 1 unreadable declaration site(s)", report)

    def test_the_harness_must_build_what_it_starts(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.harness(root, self.SERVICE)
            (root / "scripts/01-build.sh").write_text("")
            with self.assertRaises(SystemExit):
                cre.harness_services(root)


if __name__ == "__main__":
    unittest.main()

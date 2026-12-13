from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from databricks.sdk.service.catalog import SchemaInfo
from abac.configs import ResourcesConfig, consolidate_resources
from abac.logger import ChangeLogger
from abac.resources.policies.compiler import compile_desired_policies
from abac.resources.privileges.compiler import compile_desired_privileges
from abac.resources.securables.compiler import compile_desired_attributes
from abac.resources.tags.compiler import compile_desired_tags
from abac.types import PrivilegeType, SecurableType
from abac.validator.loader import load_config

from uc_abac_config import (
    REPO_ROOT,
    SCOPE_KEYS,
    _expand_schema_policies,
    deployment_settings,
    normalize_scope,
    prepare_deployment,
    stage_workspace_config,
)


class DeploymentSettingsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.settings_dir = self.root / "settings" / "test"
        self.settings_dir.mkdir(parents=True)
        self.common = {"warehouse_id": "shared-warehouse", "per_catalog_information_schema": True}
        self.specific = {"catalog_name": "test_core", "tag_assignment_scopes": "test_core.*"}
        self.write_settings()

    def write_settings(self) -> None:
        for name, value in (("common", self.common), ("core", self.specific)):
            (self.settings_dir / f"{name}.yml").write_text(
                yaml.safe_dump(value), encoding="utf-8"
            )

    def test_merges_common_runtime_settings_and_preserves_disabled_features(self) -> None:
        catalog, settings = deployment_settings("test", "core", {}, self.root)
        self.assertEqual(catalog, "test_core")
        self.assertEqual(settings["warehouse_id"], "shared-warehouse")
        self.assertTrue(settings["per_catalog_information_schema"])
        self.assertEqual(settings["tag_assignment_scopes"], "test_core.*")
        self.assertEqual(settings["securable_creation_scopes"], "")
        self.assertEqual(settings["privilege_management_scopes"], "")
        self.assertNotIn("catalog_name", settings)

    def test_custom_scopes_allow_only_selected_catalog_descendants(self) -> None:
        valid = " test_core.finance.* , test_core.customer.orders.* "
        self.assertEqual(
            normalize_scope(valid, "test_core", "scopes"),
            "test_core.finance.*,test_core.customer.orders.*",
        )
        for invalid in (
            "*", "test_core", "test_core.*.orders", "test_core.finance",
            "test_core_other.*", "test_idp.*", "test_core.*,test_idp.*",
            "test_core.*,", "test_core.*,,test_core.finance.*", "test_core.*;echo unsafe",
        ):
            with self.subTest(scope=invalid), self.assertRaises(ValueError):
                normalize_scope(invalid, "test_core", "scopes")

    def test_all_scope_settings_and_overrides_reject_other_catalogs(self) -> None:
        for key in SCOPE_KEYS:
            for variable in (f"{key.upper()}_INPUT", f"ABAC_{key.upper()}"):
                with self.subTest(variable=variable), self.assertRaisesRegex(ValueError, variable):
                    deployment_settings("test", "core", {variable: "test_idp.*"}, self.root)
            self.specific[key] = "test_idp.*"
            self.write_settings()
            with self.subTest(setting=key), self.assertRaisesRegex(ValueError, key):
                deployment_settings("test", "core", {}, self.root)
            del self.specific[key]
            self.write_settings()

    def test_shared_settings_cannot_enable_scopes(self) -> None:
        self.common["privilege_management_scopes"] = "test_idp.*"
        self.write_settings()
        with self.assertRaisesRegex(ValueError, "must not define catalog scopes"):
            deployment_settings("test", "core", {}, self.root)

    def test_catalog_settings_cannot_override_common_runtime_settings(self) -> None:
        self.specific["warehouse_id"] = "catalog-specific-warehouse"
        self.write_settings()
        with self.assertRaisesRegex(ValueError, "may only define catalog_name and scopes"):
            deployment_settings("test", "core", {}, self.root)

    def test_all_deployments_exclude_assigners_and_assumers_from_dumps(self) -> None:
        for path in sorted((REPO_ROOT / "settings").glob("*/*.yml")):
            if path.name == "common.yml":
                continue
            with self.subTest(environment=path.parent.name, catalog=path.stem):
                _, settings = deployment_settings(path.parent.name, path.stem, {})
                self.assertEqual(
                    settings["exclude_tables"], "governed_tag_assigners,group_assumers"
                )

    def test_environment_warehouses_use_confirmed_values(self) -> None:
        expected = {
            "dev": "39e89b84832b6643",
            "uat-default": "8500f0d8c55256fd",
            "prod-default": "44dfaccd68ca8411",
            "test-default": "",
            "preprod-default": "",
            "prod-analytics": "",
        }
        for environment, warehouse in expected.items():
            path = REPO_ROOT / "settings" / environment / "common.yml"
            with self.subTest(environment=environment):
                settings = yaml.safe_load(path.read_text(encoding="utf-8"))
                self.assertEqual(settings["warehouse_id"], warehouse)

    def test_dump_cli_uses_merged_exclusions_without_fetching_access_rules(self) -> None:
        from abac.cli.commands import run_cli
        from abac.dumper import select_table_specs
        from abac.dumper.selection import build_fetch_options

        _, settings = deployment_settings("dev", "core", {})
        settings_file = self.root / "merged.yml"
        settings_file.write_text(yaml.safe_dump(settings), encoding="utf-8")
        with patch.dict("os.environ", {}, clear=True), \
             patch("abac.cli.commands.WorkspaceClient"), \
             patch("abac.cli.commands.dump_state") as dump:
            result = run_cli([
                "--settings-file", str(settings_file), "dump",
                "--config-dir", str(self.root), "--warehouse-id", "test-warehouse",
            ])
        self.assertEqual(result, 0)
        exclusion = dump.call_args.kwargs["exclude_tables"]
        selected = select_table_specs(exclude_tables=exclusion)
        self.assertEqual(
            {spec.name for spec in selected},
            {spec.name for spec in select_table_specs()} - {"governed_tag_assigners", "group_assumers"},
        )
        self.assertFalse(build_fetch_options(selected).governed_tag_assigners)
        self.assertFalse(build_fetch_options(selected).group_assumers)


class WorkflowSnapshotTests(unittest.TestCase):
    def test_single_workflow_covers_environments_and_serializes_runs(self) -> None:
        workflows = REPO_ROOT / ".github" / "workflows"
        self.assertEqual(list(workflows.glob("deploy-uc-abac-*-catalog.yml")), [])
        workflow = yaml.safe_load(
            (workflows / "deploy-uc-abac.yml").read_text(encoding="utf-8")
        )
        inputs = workflow[True]["workflow_dispatch"]["inputs"]
        self.assertEqual(
            set(inputs["target_environment"]["options"]),
            {path.name for path in (REPO_ROOT / "settings").iterdir() if path.is_dir()},
        )
        self.assertTrue(inputs["dry_run"]["default"])
        self.assertFalse(workflow["concurrency"]["cancel-in-progress"])
        self.assertIn("${{ inputs.target_environment }}", workflow["concurrency"]["group"])
        self.assertFalse(any(name.endswith("_scopes") for name in inputs))

    def test_all_previews_and_approval_precede_deployment_and_dump(self) -> None:
        workflow = yaml.safe_load(
            (REPO_ROOT / ".github" / "workflows" / "deploy-uc-abac.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        self.assertEqual(jobs["deploy-preview"]["needs"], "validate")
        self.assertEqual(jobs["deploy-approve"]["needs"], "deploy-preview")
        self.assertEqual(jobs["deploy"]["needs"], "deploy-approve")
        self.assertEqual(jobs["dump"]["needs"], "deploy")
        for name, phase in (
            ("validate", "validate"), ("deploy-preview", "preview"),
            ("deploy", "deploy"), ("dump", "dump"),
        ):
            self.assertTrue(any(
                step.get("run") == f"bash .github/scripts/run-uc-abac-catalogs.sh {phase}"
                for step in jobs[name]["steps"]
            ))
        for name in ("deploy-approve", "deploy", "dump"):
            self.assertEqual(jobs[name]["if"], "${{ !inputs.dry_run }}")


class SchemaPolicyExpansionTests(unittest.TestCase):
    def config(self) -> dict:
        return {
            "definitions": {},
            "resources": {"groups": {"viewer": {"name": "viewer"}}, "catalogs": {
                "test_core": {
                    "policies": [
                        {"name": "pii", "type": "mask", "function": "test_core.gov.mask",
                         "to": ["account users"],
                         "columns": [{"alias": "pii", "has_tags": {"aal_pii_category": "basic"}}]},
                        {"name": "dc", "type": "filter", "function": "test_core.gov.filter",
                         "to": ["account users"], "has_tags": {"data_classification": "confidential"},
                         "columns": [{"constant": "confidential"}]},
                        {"name": "manage", "type": "grant", "for": "schema",
                         "to": ["admin"], "privileges": ["manage"]},
                    ],
                    "schemas": [
                        {"name": "domain", "tags": {"domain": "test"},
                         "policies": [{"name": "reader", "type": "grant",
                                       "to": ["reader"], "privileges": ["read"]}]},
                        {"name": "platform_governance"},
                    ],
                },
                "test_default": {"schemas": [{"name": "raw"}]},
            }},
        }

    @patch("databricks.sdk.WorkspaceClient")
    def test_expands_to_declared_and_discovered_schemas_without_catalog_policies(self, client) -> None:
        client.return_value.schemas.list.return_value = [
            SchemaInfo(name="domain"), SchemaInfo(name="source"),
            SchemaInfo(name="created_since_last_run"), SchemaInfo(name="information_schema"),
        ]
        expanded = _expand_schema_policies(
            self.config(), discover_schemas=True
        )["resources"]
        self.assertEqual(expanded["groups"], {"viewer": {"name": "viewer"}})
        catalogs = expanded["catalogs"]
        client.return_value.schemas.list.assert_called_once_with(catalog_name="test_core")
        core = catalogs["test_core"]
        self.assertEqual([p["name"] for p in core["policies"]], ["manage"])
        schemas = {schema["name"]: schema for schema in core["schemas"]}
        self.assertEqual(
            set(schemas), {"domain", "platform_governance", "source", "created_since_last_run"}
        )
        for schema in schemas.values():
            self.assertEqual(
                {p["name"] for p in schema["policies"] if p["type"] != "grant"}, {"pii", "dc"}
            )
        self.assertEqual(schemas["domain"]["tags"], {"domain": "test"})
        self.assertEqual(schemas["domain"]["policies"][0]["name"], "reader")
        self.assertEqual(catalogs["test_default"], {"schemas": [{"name": "raw"}]})
        resolved = ResourcesConfig.model_validate(consolidate_resources(expanded))
        policies = compile_desired_policies(
            resolved, {"aal_pii_category", "data_classification"}, ChangeLogger()
        )
        self.assertEqual(
            {(p.securable_type, p.securable_full_name, p.name) for p in policies},
            {(SecurableType.SCHEMA, f"test_core.{name}", policy)
             for name in schemas for policy in ("pii", "dc")},
        )

    @patch("databricks.sdk.WorkspaceClient")
    def test_offline_expansion_does_not_authenticate_and_rejects_duplicate_policies(self, client) -> None:
        config = self.config()
        _expand_schema_policies(config)
        client.assert_not_called()
        config["resources"]["catalogs"]["test_core"]["schemas"][0]["policies"].append(
            {"name": "pii", "type": "mask"}
        )
        with self.assertRaisesRegex(ValueError, "Duplicate inherited policy"):
            _expand_schema_policies(config)

    @patch("databricks.sdk.WorkspaceClient")
    def test_discovery_errors_are_not_silently_ignored(self, client) -> None:
        client.return_value.schemas.list.side_effect = PermissionError("cannot list schemas")
        with self.assertRaisesRegex(PermissionError, "cannot list schemas"):
            _expand_schema_policies(self.config(), discover_schemas=True)
        client.return_value.schemas.list.side_effect = None
        client.return_value.schemas.list.return_value = [SchemaInfo()]
        with self.assertRaisesRegex(ValueError, "unnamed schema"):
            _expand_schema_policies(self.config(), discover_schemas=True)


class CatalogIsolationTests(unittest.TestCase):
    schema_managers = {
        "dev": {
            "Data Platform-OE-AAL-ADPDBX-default-dev-automation-wsadmin",
            "OE-AAL-ADPDBX-default-dev-users-wsadmin",
        },
        "test-default": {
            "Data Platform-OE-AAL-ADPDBX-dflt-test-automation-wsadmin",
            "oe-aal-adpdbx-default-test-users-wsadmin",
        },
        "uat-default": {
            "Data Platform-ADPDBX-OE-AAL2-uat-test-automation-wsadmin",
            "OE-AAL-ADPDBX-default-uat-users-wsadmin",
        },
        "preprod-default": {
            "Data Platform-ADPDBX-OE-AAL2-prp-test-automation-wsadmin",
            "OE-AAL-ADPDBX-default-prp-users-wsadmin",
        },
        "prod-default": {
            "Data Platform-OE-AAL-ADPDBX-dflt-prod-automation-wsadmin",
            "OE-AAL-ADPDBX-default-prod-users-wsadmin",
        },
    }

    def test_core_roles_get_compute_access_in_every_core_environment(self) -> None:
        for path in sorted((REPO_ROOT / "settings").glob("*/core.yml")):
            environment = path.parent.name
            env = {
                "test-default": "test", "uat-default": "uat",
                "preprod-default": "prp", "prod-default": "prod",
            }.get(environment, environment)
            with self.subTest(environment=environment), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                catalog_name = prepare_deployment(
                    environment, "core", root / "config", root / "settings.yml", {}
                )
                config = load_config(root / "config")
                tags = compile_desired_tags(config, set(), ChangeLogger())
                grants = compile_desired_privileges(
                    config, tags, {tag.tag_name for tag in tags}, ChangeLogger()
                )
                for role in ("Analyst", "DataEngineer", "DataScience", "MLEngineer", "PlatformEngineer"):
                    group = f"OE-AAL-ADPDBX-{env}-Core-{role}"
                    self.assertIn(group, {g.name for g in config.groups.values()})
                    self.assertTrue({
                        (SecurableType.CATALOG, catalog_name, PrivilegeType.USE_CATALOG),
                        (SecurableType.SCHEMA, f"{catalog_name}.platform_compute", PrivilegeType.USE_SCHEMA),
                        (SecurableType.SCHEMA, f"{catalog_name}.platform_compute", PrivilegeType.READ_VOLUME),
                    } <= {
                        (grant.securable_type, grant.securable_full_name, grant.privilege_type)
                        for grant in grants if grant.principal.name == group
                    })

    def test_platform_governance_deployer_can_be_set_per_catalog(self) -> None:
        catalog_name, _ = deployment_settings("dev", "core", {})
        config = stage_workspace_config("dev", catalog_name)
        principal = "test-governance-deployer"
        config["resources"]["catalogs"][catalog_name]["schemas"].append({
            "$ref": "$defs/schemas/core|platform_governance",
            "$vars": {"env": "dev"},
            "policies": [{
                "$ref": "$defs/policies/grants|platform|governance_deployer",
                "$vars": {"env": "dev"},
                "to": [principal],
            }],
        })
        resolved = ResourcesConfig.model_validate(
            consolidate_resources(_expand_schema_policies(config)["resources"])
        )
        tags = compile_desired_tags(resolved, set(), ChangeLogger())
        grants = compile_desired_privileges(
            resolved, tags, {tag.tag_name for tag in tags}, ChangeLogger()
        )
        self.assertEqual(
            {
                (grant.securable_type, grant.securable_full_name, grant.privilege_type)
                for grant in grants if grant.principal.name == principal
            },
            {(SecurableType.SCHEMA, f"{catalog_name}.platform_governance",
              PrivilegeType.ALL_PRIVILEGES)},
        )

    def test_every_catalog_dumps_to_its_environment_governance_schema(self) -> None:
        expected = {
            "dev": "aal_dev_core",
            "test-default": "aal_test_core",
            "uat-default": "aal2_test_uat_core",
            "preprod-default": "aal_prp_core",
            "prod-default": "aal_prod_core",
            "prod-analytics": "aal2_prod_anlx_default",
        }
        for path in sorted((REPO_ROOT / "settings").glob("*/*.yml")):
            if path.name == "common.yml":
                continue
            with self.subTest(environment=path.parent.name, catalog=path.stem):
                _, settings = deployment_settings(path.parent.name, path.stem, {})
                self.assertEqual(
                    settings["target_schema"],
                    f"{expected[path.parent.name]}.platform_governance",
                )

    def test_dump_staging_includes_all_catalogs_without_widening_deployment(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            catalog = prepare_deployment(
                "uat-default", "idp", root / "config", root / "settings.yml", {},
                dump_config_dir=root / "dump",
            )
            deployed = load_config(root / "config")
            snapshot = load_config(root / "dump")
            self.assertEqual(set(deployed.catalogs), {catalog})
            self.assertEqual(
                set(snapshot.catalogs),
                set(stage_workspace_config("uat-default")["resources"]["catalogs"]),
            )
            self.assertGreater(len(snapshot.catalogs), 1)

    def test_stale_dump_config_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            dump = root / "dump"
            dump.mkdir()
            (dump / "stale.yaml").write_text("resources: {}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "must be empty"):
                prepare_deployment(
                    "uat-default", "core", root / "config", root / "settings.yml", {},
                    dump_config_dir=dump,
                )

    def test_dump_staging_cannot_overlap_deployment_or_settings(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for dump in (root / "config", root / "config" / "dump", root):
                with self.subTest(dump=dump), self.assertRaisesRegex(ValueError, "separate"):
                    prepare_deployment(
                        "uat-default", "core", root / "config", root / "settings.yml", {},
                        dump_config_dir=dump,
                    )

    def test_core_domain_rfa_destinations_target_only_matching_tier_readers(self) -> None:
        for path in sorted((REPO_ROOT / "settings").glob("*/core.yml")):
            environment = path.parent.name
            with self.subTest(environment=environment), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                catalog_name = prepare_deployment(
                    environment, "core", root / "config", root / "settings.yml", {}
                )
                config = load_config(root / "config")
                catalog = config.catalogs[catalog_name]
                attributes = {
                    attr.full_name: attr.rfa_destinations
                    for attr in compile_desired_attributes(config)
                    if attr.rfa_destinations is not None
                }
                expected = {}
                for schema in catalog.schemas:
                    if not (schema.tags or {}).get("aal_business_domain"):
                        self.assertIsNone(schema.rfa_destinations)
                        continue
                    tier = schema.tags["aal_quality_tier"]
                    readers = [
                        principal
                        for policy in schema.policies
                        if policy.type == "grant"
                        for principal in (policy.to or [])
                        if principal.endswith(f"-{tier}-reader")
                    ]
                    self.assertEqual(len(readers), 1)
                    expected[schema.full_name] = frozenset({
                        f"https://lrp.giam.allianz/en/?search={readers[0]}"
                    })
                self.assertEqual(len(expected), 32)
                self.assertEqual(attributes, expected)
                self.assertIsNone(catalog.rfa_destinations)
                if environment == "prod-default":
                    self.assertEqual(
                        attributes[f"{catalog_name}.billing_payments_gold"],
                        frozenset({
                            "https://lrp.giam.allianz/en/?search="
                            "OE-AAL-ADPDBX-prod-billing-payments-gold-reader"
                        }),
                    )

    def test_core_source_schemas_compile_tags_and_scoped_access(self) -> None:
        environments = {
            "dev": ("dev", "134241bc-355d-4caf-95be-a8c6a934b621"),
            "test-default": (
                "test", "Allianz Australia Insurance Limited_sp-adp-dbx-aal-test-platform-ingress ",
            ),
            "uat-default": (
                "uat", "Allianz Australia Insurance Limited_sp-adp-dbx-aal-uat-platform-ingress",
            ),
            "preprod-default": (
                "prp", "Allianz Australia Insurance Limited_sp-adp-dbx-aal-prp-platform-ingress",
            ),
            "prod-default": (
                "prod", "Allianz Australia Insurance Limited_sp-adp-dbx-aal-prod-platform-ingress",
            ),
        }
        sources = {
            f"{source}_{layer}": (source, "bronze" if layer == "bronze" else "raw")
            for source in ("abs", "cm", "pic", "pol")
            for layer in ("bronze", "raw", "quarantine")
        }
        for environment, (env, ingress) in environments.items():
            with self.subTest(environment=environment), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                catalog_name = prepare_deployment(
                    environment, "core", root / "config", root / "settings.yml", {}
                )
                config = load_config(root / "config")
                schemas = {schema.name: schema for schema in config.catalogs[catalog_name].schemas}
                self.assertTrue(sources.keys() <= schemas.keys())
                tags = compile_desired_tags(config, set(), ChangeLogger())
                desired = compile_desired_privileges(
                    config, tags, {tag.tag_name for tag in tags}, ChangeLogger()
                )
                managers = stage_workspace_config(environment)["definitions"]["principals"][
                    "schema_managers"
                ]
                source_names = {f"{catalog_name}.{name}" for name in sources}
                self.assertEqual(
                    {
                        grant.securable_full_name
                        for grant in desired
                        if grant.principal.name == ingress
                        and grant.privilege_type == PrivilegeType.ALL_PRIVILEGES
                    },
                    source_names,
                )
                for name, (source, tier) in sources.items():
                    full_name = f"{catalog_name}.{name}"
                    self.assertEqual(
                        {
                            tag.tag_name: tag.tag_value
                            for tag in tags if tag.securable_full_name == full_name
                        },
                        {"aal_source_system": source, "aal_quality_tier": tier},
                    )
                    grants = {
                        (grant.principal.name, grant.privilege_type)
                        for grant in desired if grant.securable_full_name == full_name
                    }
                    self.assertEqual(
                        grants,
                        {(ingress, PrivilegeType.ALL_PRIVILEGES)}
                        | {
                            (f"OE-AAL-ADPDBX-{env}-finance-contributor", privilege)
                            for privilege in (
                                PrivilegeType.USE_SCHEMA, PrivilegeType.SELECT,
                                PrivilegeType.EXECUTE, PrivilegeType.READ_VOLUME,
                            )
                        }
                        | {
                            (manager, privilege)
                            for manager in managers
                            for privilege in (
                                PrivilegeType.ALL_PRIVILEGES, PrivilegeType.MANAGE,
                                PrivilegeType.READ_METADATA,
                            )
                        },
                    )

    def test_idp_schema_managers_get_manage_on_every_actual_schema_only(self) -> None:
        # Schemas present in UC but not declared in config (incl. ones created later).
        undeclared_suffixes = {
            "gi_hub_bpm", "gi_hub_premium", "gi_mrt_cdsw", "gi_mrt_cdsw_mstr",
            "gi_mrt_client_sensitive", "gi_mrt_dac", "gi_mrt_marketing", "gi_mrt_mdm",
            "gi_mrt_ops_wpc", "gi_mrt_pds", "gi_mrt_reporting", "gi_mrt_technical_abs",
            "pld_mrt_arm", "pld_mrt_gsss", "created_after_deployment",
        }
        for path in sorted((REPO_ROOT / "settings").glob("*/idp.yml")):
            env = path.parent.name
            managers = self.schema_managers[env]
            with self.subTest(environment=env), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                catalog_name = prepare_deployment(
                    env, "idp", root / "config", root / "settings.yml", {}
                )
                config = load_config(root / "config")
                catalog = config.catalogs[catalog_name]
                prefix = catalog.schemas[0].name.split("gi_", 1)[0]
                undeclared = {f"{prefix}{suffix}" for suffix in undeclared_suffixes}
                declared = {schema.name for schema in catalog.schemas}
                self.assertFalse(undeclared & declared)
                inventory = [(SecurableType.CATALOG, catalog_name)] + [
                    (SecurableType.SCHEMA, f"{catalog_name}.{schema}")
                    for schema in declared | undeclared
                ]
                desired = compile_desired_privileges(
                    config, set(), set(), ChangeLogger(), securable_inventory=inventory
                )
                manage = {
                    (grant.securable_type, grant.securable_full_name, grant.principal.name)
                    for grant in desired
                    if grant.privilege_type == PrivilegeType.MANAGE
                }
                self.assertEqual(manage, {
                    (SecurableType.SCHEMA, f"{catalog_name}.{schema}", manager)
                    for schema in declared | undeclared
                    for manager in managers
                })
                for manager in managers:
                    self.assertTrue({
                        PrivilegeType.ALL_PRIVILEGES, PrivilegeType.MANAGE,
                        PrivilegeType.READ_METADATA,
                    } <= {
                        grant.privilege_type for grant in desired
                        if grant.securable_full_name == f"{catalog_name}.{prefix}gi_hub_agent"
                        and grant.principal.name == manager
                    })
                for schema in undeclared:
                    self.assertEqual(
                        {
                            (grant.principal.name, grant.privilege_type)
                            for grant in desired
                            if grant.securable_full_name == f"{catalog_name}.{schema}"
                        },
                        {(manager, PrivilegeType.MANAGE) for manager in managers},
                    )

    def test_core_and_default_managers_cover_existing_and_future_schemas(self) -> None:
        for env, managers in self.schema_managers.items():
            for catalog in ("core", "default"):
                if env == "prod-default" and catalog == "default":
                    continue
                with self.subTest(environment=env, catalog=catalog), tempfile.TemporaryDirectory() as temp:
                    root = Path(temp)
                    catalog_name = prepare_deployment(
                        env, catalog, root / "config", root / "settings.yml", {}
                    )
                    config = load_config(root / "config")
                    declared = {
                        schema.name for schema in (config.catalogs[catalog_name].schemas or [])
                    }
                    future = "created_after_deployment"
                    self.assertNotIn(future, declared)
                    schemas = declared | {future}
                    inventory = [(SecurableType.CATALOG, catalog_name)] + [
                        (SecurableType.SCHEMA, f"{catalog_name}.{schema}") for schema in schemas
                    ]
                    tags = compile_desired_tags(config, set(), ChangeLogger())
                    desired = compile_desired_privileges(
                        config, tags, {tag.tag_name for tag in tags}, ChangeLogger(),
                        securable_inventory=inventory,
                    )
                    actual_manage = {
                        (grant.securable_type, grant.securable_full_name, grant.principal.name)
                        for grant in desired
                        if grant.principal.name in managers
                        and grant.privilege_type == PrivilegeType.MANAGE
                    }
                    # Prod core temporarily lists schema managers per schema only (the
                    # catalog-wide policy is disabled), so undeclared schemas get nothing.
                    explicit_only = env == "prod-default" and catalog == "core"
                    covered = declared if explicit_only else schemas
                    self.assertEqual(actual_manage, {
                        (SecurableType.SCHEMA, f"{catalog_name}.{schema}", manager)
                        for schema in covered for manager in managers
                    })
                    self.assertEqual(
                        {
                            (grant.principal.name, grant.privilege_type)
                            for grant in desired
                            if grant.securable_full_name == f"{catalog_name}.{future}"
                        },
                        set() if explicit_only
                        else {(manager, PrivilegeType.MANAGE) for manager in managers},
                    )
                    if catalog == "core":
                        for manager in managers:
                            self.assertTrue({
                                PrivilegeType.ALL_PRIVILEGES, PrivilegeType.MANAGE,
                                PrivilegeType.READ_METADATA,
                            } <= {
                                grant.privilege_type for grant in desired
                                if grant.securable_full_name == f"{catalog_name}.abs_bronze"
                                and grant.principal.name == manager
                            })

    def test_new_default_deployments_enable_only_privilege_management(self) -> None:
        for env in ("dev", "test-default"):
            with self.subTest(environment=env):
                catalog_name, settings = deployment_settings(env, "default", {})
                self.assertEqual(settings["privilege_management_scopes"], f"{catalog_name}.*")
                for key in SCOPE_KEYS:
                    if key != "privilege_management_scopes":
                        self.assertEqual(settings[key], "")

    def test_each_configured_catalog_is_isolated_and_validates_offline(self) -> None:
        pairs = sorted(
            path for path in (REPO_ROOT / "settings").glob("*/*.yml")
            if path.name != "common.yml"
        )
        for path in pairs:
            env, catalog = path.parent.name, path.stem
            with self.subTest(environment=env, catalog=catalog), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                config_dir = root / "config"
                settings_file = root / "settings.yml"
                catalog_name = prepare_deployment(env, catalog, config_dir, settings_file, {})
                staged = yaml.safe_load((config_dir / "catalog.yaml").read_text(encoding="utf-8"))
                self.assertEqual(set(staged["resources"]["catalogs"]), {catalog_name})
                resolved = load_config(config_dir)
                self.assertEqual(set(resolved.catalogs), {catalog_name})
                policies = compile_desired_policies(
                    resolved, {"aal_pii_category", "data_classification", "pii_present"},
                    ChangeLogger(),
                )
                if catalog not in ("core", "idp"):
                    self.assertFalse(policies)
                    continue
                core_name, _ = deployment_settings(env, "core", {})
                core_resource = yaml.safe_load(next(
                    (REPO_ROOT / "configs" / "resources" / "catalogs" / env).glob("*core.yaml")
                ).read_text(encoding="utf-8"))
                automation = core_resource["definitions"]["principals"]["automation_admin"]
                group_env = {
                    "test-default": "test", "uat-default": "uat",
                    "preprod-default": "prp", "prod-default": "prod",
                }.get(env, env)
                base_exemptions = {f"OE-AAL-ADPDBX-{group_env}-contributor", automation}
                schemas = resolved.catalogs[catalog_name].schemas
                self.assertEqual(len(policies), 10 * len(schemas))
                for schema in schemas:
                    attached = [p for p in policies if p.securable_full_name == schema.full_name]
                    self.assertEqual({p.name for p in attached}, {
                        "mask_pii_basic", "mask_pii_contact", "mask_pii_financial",
                        "mask_pii_health", "mask_pii_biometric", "mask_pii_special_category",
                        "mask_pii_not_defined", "filter_dc_confidential",
                        "filter_dc_strictly_confidential", "filter_dc_not_defined",
                    })
                    for policy in attached:
                        self.assertEqual(policy.securable_type, SecurableType.SCHEMA)
                        self.assertTrue(policy.function_name.startswith(f"{core_name}.platform_governance."))
                        self.assertEqual({p.name for p in policy.to_principals}, {"account users"})
                        exemptions = {p.name for p in policy.except_principals}
                        expected = base_exemptions
                        if policy.name.startswith("filter_dc_"):
                            expected = {f"OE-AAL-ADPDBX-{group_env}-contributor"} | self.schema_managers[env]
                        if policy.name.startswith("mask_pii_") and policy.name != "mask_pii_not_defined":
                            category = policy.name.removeprefix("mask_pii_").replace("_", "-")
                            expected = expected | {f"OE-AAL-ADPDBX-{group_env}-abac-pii-{category}-viewer"}
                        self.assertEqual(exemptions, expected)
                    # Disjoint so a table matches at most one row filter per user.
                    conditions = {
                        p.name: p.when_condition for p in attached if p.name.startswith("filter_dc_")
                    }
                    pii_not_defined = "has_tag_value('pii_present', 'not_defined')"
                    self.assertEqual(conditions, {
                        "filter_dc_confidential":
                            "has_tag_value('data_classification', 'confidential') "
                            f"AND NOT {pii_not_defined}",
                        "filter_dc_strictly_confidential":
                            "has_tag_value('data_classification', 'strictly_confidential') "
                            f"AND NOT {pii_not_defined}",
                        "filter_dc_not_defined":
                            "(has_tag_value('data_classification', 'not_defined') "
                            f"OR {pii_not_defined})",
                    })

    def test_missing_catalog_fails_instead_of_loading_the_whole_environment(self) -> None:
        with self.assertRaisesRegex(ValueError, "not declared"):
            stage_workspace_config("uat-default", "nonexistent_core")

    def test_dev_iac_is_not_a_deployment_target(self) -> None:
        self.assertFalse((REPO_ROOT / "settings" / "dev-iac").exists())
        with self.assertRaisesRegex(ValueError, "Missing catalog configuration directory"):
            stage_workspace_config("dev-iac")

    def test_existing_staged_resources_cannot_leak_into_a_run(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            config_dir = root / "config"
            config_dir.mkdir()
            (config_dir / "stale-idp.yaml").write_text("resources: {}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "must be empty"):
                prepare_deployment(
                    "uat-default", "core", config_dir, root / "settings.yml", {}
                )


if __name__ == "__main__":
    unittest.main()

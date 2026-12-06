import { runScenarios, writeReceipt, scenarioIds, type ScenarioContext, type ScenarioId } from "./common.js";

/**
 * `lab-recovery-prove`: the scenario suite of design §10. Each scenario is a function below; the suite stops at
 * the first failure and writes one receipt per scenario that passed. A scenario that has not been implemented
 * yet fails with an explicit message rather than reporting a pass it did not observe.
 */

export interface Scenario {
  id: ScenarioId;
  title: string;
  /** Runs against the lab that `lab-recovery-up` started. */
  run(): Promise<{ pass: boolean; detail: Record<string, unknown> }>;
}

/**
 * The scenarios are written against the lab containers and the package's own commands. They are declared here
 * so the suite's shape is reviewable, and an unimplemented one refuses instead of silently passing.
 */
export function scenarios(implementations: Partial<Record<ScenarioId, Scenario["run"]>> = {}): Scenario[] {
  const titles: Record<ScenarioId, string> = {
    S1: "base backup, workload, PITR to an instant between two markers",
    S2: "delete one archived segment",
    S3: "stop the runner past the RPO with writes",
    S4: "docker kill and volume removal of the primary, restore latest",
    S5: "archive and backup without the key; restore in a separate process with the escrowed key",
    S6: "restore with no key then with a different key",
    S7: "corrupt one byte of a WAL object and of a base part",
    S8: "key rotation between two base backups",
    S9: "archive_command retried after a failed mv, same name with other content, spool missing",
    S11: "no writes for longer than the RPO, then PITR inside the idle period",
    S12: "archive and backup against the restored database hit the fence",
    S13: "second runner, pre-existing object with another size, doctor with the writer key",
    S14: "base backups stop while archiving continues",
    S15: "optional target down during archiving, then replicate",
  };
  return scenarioIds().map((id) => {
    const key = id as ScenarioId;
    return {
      id: key,
      title: titles[key],
      run:
        implementations[key] ??
        (async () => {
          throw new Error(`scenario ${key} is not implemented in this build; see design §10`);
        }),
    };
  });
}

export function makeContext(
  list: readonly Scenario[],
  write: (name: string, value: unknown) => Promise<string> = writeReceipt,
): ScenarioContext {
  const byId = new Map(list.map((scenario) => [scenario.id, scenario]));
  const outcomes = new Map<ScenarioId, { pass: boolean; detail: Record<string, unknown> }>();
  return {
    async run(id) {
      const scenario = byId.get(id);
      if (!scenario) throw new Error(`unknown scenario ${id}`);
      const outcome = await scenario.run();
      outcomes.set(id, outcome);
      return outcome;
    },
    async receipt(id) {
      await write(id, {
        scenario: id,
        title: byId.get(id)?.title ?? null,
        at: new Date().toISOString(),
        ...outcomes.get(id),
      });
    },
  };
}

if (process.argv[1] && process.argv[1].endsWith("prove.ts")) {
  const list = scenarios();
  const result = await runScenarios(makeContext(list));
  console.log(JSON.stringify({ passed: result.passed, failed: result.failed }, null, 2));
  process.exitCode = result.exitCode;
}

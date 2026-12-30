wait_image_health() {
  local target=$1
  docker run --rm -i --network "$network" "$toolchain" node --input-type=module - "$target" <<'JS'
import { setTimeout } from 'node:timers/promises';

const target = process.argv[2];
for (let attempt = 0; attempt < 30; attempt += 1) {
  try {
    const response = await fetch(`http://${target}:8080/healthz`, { signal: AbortSignal.timeout(1000) });
    await response.body?.cancel();
    if (response.ok) process.exit(0);
  } catch (error) {
    if (attempt === 29) console.error(error);
  }
  if (attempt < 29) await setTimeout(1000);
}
console.error(`Image health did not become ready for ${target}`);
process.exitCode = 1;
JS
}

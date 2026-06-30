/**
 * File search tool example (Node.js)
 */

import { readdirSync, statSync } from 'fs';
import { join } from 'path';
import { EphemeralClient, ToolInterface, ParamType } from '../src';

async function main() {
  // Create client
  const client = new EphemeralClient({
    endpoint: '127.0.0.1:50053',
    sessionId: 'typescript_demo',
    jwtToken: 'demo_token',
    toolPrefix: 'desktop',
  });

  // Connect
  await client.connect();
  console.log('✓ Connected to Ephemeral Gateway');

  // Define tool interface
  const interface_: ToolInterface = {
    description: 'Search for files in a directory',
    inputParams: [
      { name: 'path', type: ParamType.String, required: true },
      { name: 'pattern', type: ParamType.String, required: true },
      { name: 'max_results', type: ParamType.Integer, default: 10 },
    ],
    outputParams: [
      { name: 'files', type: ParamType.Array },
      { name: 'count', type: ParamType.Integer },
    ],
    tags: ['filesystem', 'search'],
  };

  // Register tool
  await client.registerTool(
    'file.search.v1',
    interface_,
    async (params) => {
      const path = params.path as string;
      const pattern = params.pattern as string;
      const maxResults = (params.max_results as number) || 10;

      const matches: string[] = [];

      function searchDir(dir: string) {
        try {
          const entries = readdirSync(dir);

          for (const entry of entries) {
            if (matches.length >= maxResults) break;

            const fullPath = join(dir, entry);
            const stat = statSync(fullPath);

            if (stat.isFile() && matchPattern(entry, pattern)) {
              matches.push(fullPath);
            }
          }
        } catch (error) {
          // Skip errors
        }
      }

      searchDir(path);

      return {
        files: matches,
        count: matches.length,
      };
    }
  );

  console.log('✓ File search tool registered: ephemeral.desktop.file.search.v1');
  console.log('  Waiting for invocations...');

  // Keep running
  process.on('SIGINT', async () => {
    console.log('\nDisconnecting...');
    await client.disconnect();
    process.exit(0);
  });
}

function matchPattern(name: string, pattern: string): boolean {
  if (pattern === '*') return true;

  if (pattern.includes('*')) {
    const parts = pattern.split('*');
    let idx = 0;

    for (let i = 0; i < parts.length; i++) {
      const part = parts[i];
      if (!part) continue;

      const pos = name.indexOf(part, idx);
      if (pos === -1) return false;

      if (i === 0 && pos !== 0) return false;

      idx = pos + part.length;
    }

    return true;
  }

  return name === pattern;
}

main().catch(console.error);

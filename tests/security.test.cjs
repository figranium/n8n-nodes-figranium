'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const ts = require('typescript');

function loadTypeScript(relativePath) {
  const source = fs.readFileSync(path.join(__dirname, '..', relativePath), 'utf8');
  const compiled = ts.transpileModule(source, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText;
  const exports = {};
  vm.runInNewContext(compiled, {
    exports,
    require(id) {
      if (id === 'n8n-workflow') {
        return {
          NodeConnectionTypes: { Main: 'main' },
          NodeOperationError: class NodeOperationError extends Error { constructor(_node, message) { super(message); } },
        };
      }
      throw new Error('Unexpected runtime dependency: ' + id);
    },
  }, { filename: relativePath });
  return exports;
}

const { Figranium } = loadTypeScript('nodes/Figranium/Figranium.node.ts');
const { FigraniumApi } = loadTypeScript('credentials/FigraniumApi.credentials.ts');

test('every authenticated operation refuses HTTP redirects', async () => {
  const node = new Figranium();
  const cases = [
    { resource: 'execute', operation: 'execute', taskId: 'task-1', variables: { values: [] } },
    { resource: 'task', operation: 'list' },
    { resource: 'task', operation: 'create', name: 'Example', url: 'https://example.com', mode: 'scrape', taskAdditionalFields: {} },
    { resource: 'task', operation: 'update', taskId: 'task-1', taskUpdateFields: {} },
    { resource: 'task', operation: 'delete', taskId: 'task-1' },
    { resource: 'execution', operation: 'list' },
  ];
  for (const params of cases) {
    const requests = [];
    const context = {
      getInputData: () => [{ json: {} }],
      getCredentials: async () => ({ baseUrl: 'https://figranium.example' }),
      getNodeParameter: (name) => params[name],
      getNode: () => ({ name: 'Figranium' }),
      helpers: {
        httpRequestWithAuthentication: async function (credential, options) {
          assert.equal(credential, 'figraniumApi');
          requests.push(options);
          return { ok: true };
        },
      },
    };
    await node.execute.call(context);
    assert.equal(requests.length, 1, params.resource + '/' + params.operation);
    assert.equal(requests[0].disableFollowRedirect, true, params.resource + '/' + params.operation);
    assert.match(requests[0].url, /^https:\/\/figranium\.example\/api\//);
  }
});

test('Task dropdown also refuses authenticated redirects', async () => {
  const node = new Figranium();
  let request;
  await node.methods.loadOptions.getTasks.call({
    getCredentials: async () => ({ baseUrl: 'https://figranium.example' }),
    helpers: {
      httpRequestWithAuthentication: async function (_credential, options) {
        request = options;
        return { tasks: [] };
      },
    },
  });
  assert.equal(request.disableFollowRedirect, true);
});

test('credential verification refuses redirects too', () => {
  const credential = new FigraniumApi();
  assert.equal(credential.test.request.disableFollowRedirect, true);
});

test('schedule operations are not advertised and old flows fail before sending credentials', async () => {
  const node = new Figranium();
  const resource = node.description.properties.find(p => p.name === 'resource');
  assert.ok(!resource.options.some(option => option.value === 'schedule'));
  const context = {
    getInputData: () => [{json:{}}],
    getCredentials: async () => ({baseUrl:'https://figranium.example'}),
    getNodeParameter: name => ({resource:'schedule', operation:'set'})[name],
    getNode: () => ({name:'Figranium'}),
    helpers: {httpRequestWithAuthentication: async () => assert.fail('must not send request')},
  };
  await assert.rejects(node.execute.call(context), /workspace session/);
});

test('invalid and path-segment Task IDs never send a request', async () => {
  const node = new Figranium();
  for (const taskId of ['', ' ', '.', '..']) {
    await assert.rejects(node.execute.call({
      getInputData: () => [{json:{}}],
      getCredentials: async () => ({baseUrl:'https://figranium.example'}),
      getNodeParameter: name => ({resource:'execute',operation:'execute',taskId,variables:{values:[]}})[name],
      getNode: () => ({name:'Figranium'}),
      helpers: {httpRequestWithAuthentication: async () => assert.fail('must not send request')},
    }), /valid Task ID/);
  }
});

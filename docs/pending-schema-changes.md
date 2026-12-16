# Pending schema changes

The `OpcUaServer` controller classes have two temporary fields, `namespace_uri`
and `object_name`. They belong in the OpcUaServer schema. Until the schema is
changed and the models are regenerated, the fields are defined in
`src/opensemantic/lab/_controller.py` and `src/opensemantic/lab/v1/_controller.py`.

## Target file

`world.opensemantic.lab/base/Category/OSW89fda9fed80b41b1ad4c0c011e645600.slot_jsonschema.json`

Add both properties to `properties`, after `url`.

## Properties

The outer braces make the block valid JSON on its own. Copy the two keys inside
them into `properties`, after `url`.

```json
{
"namespace_uri": {
    "title": "Namespace URI",
    "title*": {
        "de": "Namespace-URI"
    },
    "description": "The namespace URI that the server registers (e.g. http://example.org)",
    "description*": {
        "de": "Die Namespace-URI, die der Server registriert (z.B. http://example.org)"
    },
    "type": "string",
    "format": "uri",
    "default": "http://example.org"
},
"object_name": {
    "title": "Object name",
    "title*": {
        "de": "Objektname"
    },
    "description": "The browse name of the object that holds the channel variables",
    "description*": {
        "de": "Der Browse-Name des Objekts, das die Kanalvariablen enthaelt"
    },
    "type": "string",
    "default": "MyObject"
}
}
```

## Steps after the schema change

1. Merge, then create a new tag of `world.opensemantic.lab`. The generator
   downloads only tag zips. `main` already holds one unreleased commit,
   `f79fb45` (27 files), which the tag includes.
2. Regenerate with generator 0.4.8 (about 15 minutes, needs
   `accounts.pwd.yaml`).
3. Replace `_model.py` and `v1/_model.py`.
4. Remove the temporary fields from both controller files.
5. Upload the page package to `wiki-dev`.

## Limit until then

OSL does not know the two fields. An entity that is loaded from OSL probably
lacks them, so the server uses the defaults (`http://example.org` at index 2,
object `MyObject`).

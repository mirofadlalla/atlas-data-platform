# Domain packs (optional)

A pack is a YAML file of extra Silver rules keyed by dataset name. **No pack is loaded by default**,
so no dataset name has built-in behaviour. Enable one per deployment with `ATLAS_DOMAIN_PACK`:

```bash
ATLAS_DOMAIN_PACK=my_pack                      # transform/silver/packs/my_pack.yaml
ATLAS_DOMAIN_PACK=/path/to/my_pack.yaml        # or any YAML file
```

A pack that cannot be found fails the run; it never falls back to another pack.
For the file format see `examples/ecommerce/packs/ecommerce.yaml`.
An approved contract is the preferred way to define rules for a tenant's dataset; a pack is for rules
that a whole deployment wants to apply to datasets of a given name.

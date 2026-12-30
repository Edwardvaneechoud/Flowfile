# Explode a bill of materials

The [Explode hierarchy](../nodes/combine.md#explode-hierarchy) node turns a parent → child table into a list of everything each item contains. This page shows its three outputs on one small example, and the steps that turn them into a purchase list, a cost price or an account balance.

**Flow:** [`bill_of_materials_explosion.yaml`](https://github.com/edwardvaneechoud/Flowfile/blob/main/data/templates/flows/bill_of_materials_explosion.yaml) ·
In-app: Help & more → Templates → "Bill of Materials Explosion" · Data: `data/templates/bom_lines.csv` and `part_costs.csv`

## The data

One row says how many of a component go into one assembly:

| assembly | component | qty |
|---|---|--:|
| bike | frame | 1 |
| bike | wheel | 2 |
| bike | screw | 10 |
| frame | screw | 6 |
| wheel | screw | 2 |

## The three outputs

**Parent column** is `assembly`, **Child column** is `component`, **Quantity column** is `qty`, and **Top-level items only** is on.

=== "Totals"

    | ancestor | descendant | level | quantity | is_leaf |
    |---|---|--:|--:|---|
    | bike | frame | 1 | 1 | false |
    | bike | wheel | 1 | 2 | false |
    | bike | screw | 1 | 20 | true |

    A bike needs 20 screws: 10 of its own, 6 in the frame and 2 in each of the 2 wheels.

=== "Levels"

    | ancestor | descendant | level | quantity | is_leaf |
    |---|---|--:|--:|---|
    | bike | frame | 1 | 1 | false |
    | bike | wheel | 1 | 2 | false |
    | bike | screw | 1 | 10 | true |
    | bike | screw | 2 | 10 | true |

    The same 20 screws, split by how deep they sit.

=== "Paths"

    | ancestor | descendant | level | parent | quantity_per | quantity | path |
    |---|---|--:|---|--:|--:|---|
    | bike | frame | 1 | bike | 1 | 1 | [bike, frame] |
    | bike | screw | 2 | frame | 6 | 6 | [bike, frame, screw] |
    | bike | wheel | 1 | bike | 2 | 2 | [bike, wheel] |
    | bike | screw | 2 | wheel | 2 | 4 | [bike, wheel, screw] |
    | bike | screw | 1 | bike | 10 | 10 | [bike, screw] |

    One row per route, in the order of an indented bill of materials (`is_leaf` not shown).

With **Top-level items only** off, the frame and the wheel are exploded as well.

## Recipes

| Result | Output and options | Next steps |
|---|---|---|
| **Purchase list** | Totals, **Top-level items only** | Filter `[is_leaf] = true`, join the production plan on `ancestor`, add `needed` = `[quantity] * [units]`, then group by `descendant` with the sum of `needed` |
| **Cost price** | Totals | Filter `[is_leaf] = true`, join the prices on `descendant`, add `cost` = `[quantity] * [price]`, then group by `ancestor` with the sum of `cost` |
| **Where a part is used** | Totals | Filter `[descendant] = "screw"` |
| **Low-level codes for MRP** | Levels, **Top-level items only**, **Include each item itself** | Group by `descendant` with the max of `level` |
| **Indented bill of materials** | Paths, **Top-level items only** | Filter `[ancestor] = "bike"` and indent by `level` |
| **Account balances** | Totals, **Include each item itself**, no quantity column | Join the journal on `descendant`, then group by `ancestor` with the sum of the amount |

For the purchase list, left join the stock on `descendant` and use `[needed] - coalesce([on_hand], 0)` to get what is left to buy.

## In Python

The purchase list, the routes of a part and the account balances:

```python
--8<-- "docs/examples/explode_hierarchy.py:example"
```

# Architecture

How the framework and the platform split their work. Binding for all produced code, like python-style.md.

## Core decides what a component means; the platform decides storage and speed

- Core owns how a component is rebuilt (`Spec`), how references resolve (`collection=`), how relations bind and what a binding accepts (`Relation.accepts`), and which assets an automatic relation reads (`Relation.matches`).
- The platform owns rows, the statements that read them, decryption, and how many statements a read costs. It reaches core through one seam, its `Collection`, an `il.Collection`.

## A copy of core behaviour is drift

Before writing platform code that decides what a component means (rebuilding one from rows, matching upstreams, checking a binding), find where core decides it and call it, over the collection when the question spans the organisation. When core cannot answer without building, the fix belongs in core. Policy over stored rows is not a copy: which rows a write refuses, removes or keeps (tenancy, repair, a relation made automatic again) stays in the platform.

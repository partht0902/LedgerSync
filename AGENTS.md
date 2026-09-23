# Agent & Contributor Guidance - LedgerSync v2.0

All AI agents and human contributors working on this repository must strictly adhere to the following documentation maintenance rules:

## Mandatory Documentation Maintenance Protocol

1. **`decisionl.md` (Technical Decisions Log)**:
   - Must be updated whenever a meaningful architectural, design, library, or storage decision is made or modified.
   - Preserves existing decision records. Marks superseded decisions as superseded and links their replacements.
   - Links to and reuses [docs/architecture_decision_record.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/docs/architecture_decision_record.md).

2. **`context.md` (Current Project State & Handoff)**:
   - Must be refreshed after every meaningful milestone and before handing work back to the user.
   - Accurately tracks gate completion status, verification logs, exact commands executed, strict ₹0 cost compliance, and next concrete actions.

3. **`flow.md` (Execution & Call Flow)**:
   - Must be updated whenever entry points, function signatures, call order, or database persistence behaviors change.
   - Traces implementation directly from real code symbols and maintain function reference tables and Mermaid diagrams.

4. **Strict ₹0 Constraint**:
   - All code, scripts, database options, and tests must execute 100% locally with zero paid APIs or cloud dependencies.

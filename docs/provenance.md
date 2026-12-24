# Provenance

Where the files of this repository come from, and which check holds what they
say. The rules are those of go-fabric
([its page](https://github.com/thingfabric/go-fabric/blob/v0.46.0/docs/reference/provenance.md));
the check here is the Go test
[`script/headercheck`](../script/headercheck/headercheck_test.go).

## Rules

1. The MQTT standards 5.0 and 3.1.1 are cited by section and statement number,
   the names they define and their values; what they ask stands in this
   project's own words. No file has a sentence of them.
2. Comments and pages are in this project's own words and cite the source whose
   behaviour they describe, with file, lines and commit.
3. A file with a portion of another project names it in the second line of its
   head, with holder and licence:

   ```text
   // SPDX-License-Identifier: MIT
   // Copyright (C) 2026 The go-mqtt Authors. Portions derived from <project>, Copyright <years> <holder>, <licence>.
   ```

   The authors are those of [`AUTHORS`](../AUTHORS). A further project follows
   as a sentence of the same form on the same line. A portion is about five
   statements, members or table rows in the source's order that neither a
   protocol nor a required behaviour fixes; in doubt it is one. A test that names
   a project as where a value, a case or a behaviour is from has its notice too.
4. A file, or a connected part of it, that follows a source file function by
   function says so in a comment of its own:
   `// Structure: parallel to <path> (<project>) — <reason>.`
5. What a file says of its origin is true. Another project is described, not
   judged.
6. A comment or a page says what holds and why, without the number of a working
   paper.

## Checks

| Rule | Check | Runs |
| --- | --- | --- |
| 1 | `make spectext-check`: eight words of the MQTT standards in a row, in any tracked text without a row of `verbatim.tsv` | locally; `MQTT_SPEC_TEXT` names the directory with the two documents as text files |
| 3, 4 | `TestAuthors`, `TestHeads`: every tracked file has its head or a row of `unheaded.tsv`; a comment that states a port, a portion or a structure, and a test that names a project, have the notice or a row of `decided.tsv` | with the tests |
| 3 | `TestNotices`: [THIRD-PARTY-NOTICES.md](../THIRD-PARTY-NOTICES.md) lists exactly the works the files name, with the notice and the licence texts of `works.tsv` | with the tests |
| 6 | `TestNoLabels`; `TestNoPapers`: briefs, reads, reviews and reports are kept outside the repository | with the tests |

`TestGuardRefuses` and `TestSpecificationTextFinds` plant a case for each. The
lists stand beside the test:

| File | Holds |
| --- | --- |
| `works.tsv` | the works: name, notice, licence, texts, and the expression a comment names it by |
| `unheaded.tsv` | the files without a head, the work they are of, and the reason |
| `decided.tsv` | the files that name a work and have no portion of it, with what was read |
| `labelled.tsv` | the files that may have the number of a working paper, with the reason |
| `verbatim.tsv` | the licence texts the comparison with the specification leaves out |

## Limits

The checks hold what a file says, not whether it says enough: text, lists or a
structure taken over without a word of it are found by comparing with the
sources, which is a read and no part of the tests. A sentence of a
standard told in other words is found by reading only. The rules hold for
the tree at a commit, not for earlier ones.

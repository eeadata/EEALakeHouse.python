"""The dataflow folder layout every catalog backend shares.

An Area (dataflow) folder holds ``draft`` (work in progress), ``versions``
(frozen copies, one folder per version) and ``reference``/``references``
(shared reference data); `update_latest_release` puts views over the latest
version at the Area's root and tags them `PUBLIC_TAG`, and `publish` copies
the tagged views out.
"""

from __future__ import annotations

DRAFT_FOLDER = "draft"
# Where draft_to_version puts versions: a sibling of the draft folder, as in
# debugger/bathing_water/README.md's layout (…bwd.draft / …bwd.versions).
VERSIONS_FOLDER = "versions"

# The tag update_latest_release puts on the views it creates (and removes from
# everything under the Area's versions folder); publish copies the views that carry it.
PUBLIC_TAG = "#public"

# The Area's own folders publish never copies from: work in progress, the
# frozen versions, and the shared reference data.
REFERENCE_FOLDER = "reference"
# Either spelling is a dataflow's reference folder.
REFERENCE_FOLDERS = (REFERENCE_FOLDER, "references")
NOT_PUBLISHED = (DRAFT_FOLDER, VERSIONS_FOLDER, *REFERENCE_FOLDERS)

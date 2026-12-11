from ..push_ingest import push_ingest_panels
from . import section

@section
def _(panels):
    return push_ingest_panels(panels, table_id_filter_enabled=True)

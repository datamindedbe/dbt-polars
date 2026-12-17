# Appended by the template's CI: two local test catalogs for the reference catalog
import tempfile

PRIMARY_CATALOG_OPTIONS = {"root": tempfile.mkdtemp()}
SECONDARY_CATALOG_OPTIONS = {"root": tempfile.mkdtemp()}

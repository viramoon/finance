"""Display and derivation checks shared by offline publication adapters."""

from ...core.epoch import unix_nanos
from ...core.object_ref import CatalogIndex, Envelope, LicensePolicy, ObjectRef


def require_display(catalog: CatalogIndex, ref: ObjectRef, checked_ns: int) -> Envelope:
    unix_nanos(checked_ns)
    stack = [ref]
    checked = set()
    while stack:
        item = stack.pop()
        if item in checked:
            continue
        current = catalog.get(item)
        if (
            current is None
            or current.visibility_partition != "dev"
            or current.quality_status not in {"verified", "synthetic"}
            or current.review_state == "revoked"
            or current.as_of_ns > checked_ns
            or not current.license.display_allowed
            or not current.license.is_active(checked_ns)
        ):
            raise ValueError("Unapproved display dependency")
        for dep in current.dependencies:
            parent = catalog.get(dep)
            if parent is None or not current.license.is_compatible_downstream(
                parent.license
            ):
                raise ValueError("Invalid display permission chain")
            stack.append(dep)
        checked.add(item)
    envelope = catalog.get(ref)
    if envelope is None:
        raise ValueError("Missing pinned object")
    return envelope


def derived_license(
    catalog: CatalogIndex, references, *, hosted: bool = True
) -> LicensePolicy:
    """The display of a result may grant no more than its least permissive parent."""
    policies = []
    for ref in references:
        env = catalog.get(ref)
        if (
            env is None
            or env.visibility_partition != "dev"
            or not env.license.derive_allowed
        ):
            raise ValueError("Missing development input")
        policies.append(env.license)
    if not policies:
        raise ValueError("Missing research dependency")
    return LicensePolicy(
        license_id="research-derived-v1",
        cross_device=all(p.cross_device for p in policies),
        hosted_colab=hosted and all(p.hosted_colab for p in policies),
        display_allowed=all(p.display_allowed for p in policies),
        derive_allowed=True,
        expires_at_ns=min(
            (p.expires_at_ns for p in policies if p.expires_at_ns is not None),
            default=None,
        ),
    )

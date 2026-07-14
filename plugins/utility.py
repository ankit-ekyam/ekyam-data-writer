from typing import Any, Dict, List, Union

def unwrap_ekyam_item(source_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Unwrap Kafka → payload → data → ekyam_standard for a single item.
    """
    current = source_data

    while isinstance(current, dict):
        if "ekyam_standard" in current and isinstance(current["ekyam_standard"], dict):
            current = current["ekyam_standard"]
            continue

        if "payload" in current and isinstance(current["payload"], dict):
            current = current["payload"]
            continue

        if "data" in current and isinstance(current["data"], dict):
            current = current["data"]
            continue

        break

    if not isinstance(current, dict):
        raise TypeError(
            f"Expected dict after unwrapping, got {type(current).__name__}: {current}"
        )

    return current

def unwrap_to_list(source_data: Any) -> List[Dict[str, Any]]:
    """
    Normalize Kafka input into a list of unwrapped ekyam_standard dicts.

    Supports:
    - payload.data as list   (old)
    - payload.data as dict   (new)
    - data as list
    - data as dict
    - single item dict
    """

    # Case 1: Already a list
    if isinstance(source_data, list):
        return [
            unwrap_ekyam_item(i) if isinstance(i, dict) else i
            for i in source_data
        ]

    # Non-dict fallback
    if not isinstance(source_data, dict):
        return [source_data]

    # Case 2: payload.data
    payload = source_data.get("payload")
    if isinstance(payload, dict) and "data" in payload:
        data = payload["data"]

        if isinstance(data, list):
            return [
                unwrap_ekyam_item(i)
                for i in data
                if isinstance(i, dict)
            ]

        if isinstance(data, dict):
            return [unwrap_ekyam_item(data)]

    # Case 3: data at root
    data = source_data.get("data")

    if isinstance(data, list):
        return [
            unwrap_ekyam_item(i)
            for i in data
            if isinstance(i, dict)
        ]

    if isinstance(data, dict):
        return [unwrap_ekyam_item(data)]

    # Case 4: Single item
    return [unwrap_ekyam_item(source_data)]


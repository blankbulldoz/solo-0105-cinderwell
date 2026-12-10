from dataclasses import dataclass, fields

from cinderwell.faults import Refusal


@dataclass(frozen=True, slots=True)
class Policy:
    limit_bytes: int = 32 * 1024 * 1024
    max_reads: int = 12
    chunk_bytes: int = 65536
    pause_ms: int = 0
    reap_every_ms: int = 250
    reap_items: int = 8

    @classmethod
    def parse(cls, values):
        bounds = ((1024, 256 * 1024 * 1024), (1, 48), (4096, 262144),
                  (0, 40), (40, 10000), (1, 64))
        names = [field.name for field in fields(cls)]
        if not isinstance(values, dict) or set(values) != set(names):
            raise Refusal(400, 'policy_fields', '请提交完整的六项策略值。')
        for name, (low, high) in zip(names, bounds):
            value = values[name]
            if type(value) is not int or not low <= value <= high:
                raise Refusal(400, 'policy_bounds', f'{name} 须为 {low} 至 {high} 的整数。')
        return cls(**values)

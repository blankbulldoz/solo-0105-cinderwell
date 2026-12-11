from dataclasses import asdict, dataclass

from cinderwell.control.policy import Policy
from cinderwell.faults import Refusal


@dataclass(frozen=True, slots=True)
class Edition:
    number: int
    values: Policy

    def public(self):
        return {'edition': self.number, 'values': asdict(self.values)}


class Editions:
    """All transitions are serialized by the service state lock."""

    def __init__(self):
        self.current = Edition(1, Policy())
        self.previous = None

    def _conflict(self, expected, requested):
        # 过期前置代次：把现行代次、双方策略和推荐处置一并交回调用方，
        # 调用方在同一进程内刷新后即可按当前代次重试，无需重启服务。
        raise Refusal(
            409, 'edition_changed', '现行代次已变化，须刷新后重试。',
            {
                'expected': expected,
                'current_edition': self.current.number,
                'current_values': asdict(self.current.values),
                'previous_edition': self.previous.number if self.previous else None,
                'requested_action': requested,
                'next_action': 'GET /cw/policy 刷新现行代次后，携带 current_edition 重试；'
                               '恢复场景重新评估是否仍需要 restore。',
                'process_state': 'same_process',
            },
        )

    def update(self, expected, values=None):
        if expected != self.current.number:
            self._conflict(expected, 'restore' if values is None else 'publish')
        if values is None:
            if self.previous is None:
                raise Refusal(
                    409, 'no_previous', '当前没有可恢复的前一套策略。',
                    {'expected': expected, 'current_edition': self.current.number,
                     'current_values': asdict(self.current.values),
                     'next_action': '先 POST /cw/policy 发布一套完整策略，再考虑恢复。',
                     'process_state': 'same_process'},
                )
            values = self.previous.values
        self.previous = self.current
        self.current = Edition(self.current.number + 1, values)
        return self.current

"""Check that a failed workflow stage cannot poison subsequent benchmark arrivals."""
import unittest

from mixed import ProtocolError, TenantLoad


class VoiceFixture:
    def __init__(self, failure_stage, after_commit):
        self.failure_stage = failure_stage
        self.after_commit = after_commit
        self.fence = {'session_id': 'write', 'generation': 'fixture', 'turn_epoch': 1}
        self.turns = {}

    async def command(self, request):
        stage = request['op']
        fail = stage == self.failure_stage
        if fail:
            self.failure_stage = None
            if not self.after_commit:
                raise ProtocolError('RATE_LIMITED')
        if stage == 'voice_session':
            return {'fence': self.fence}
        assert request['fence'] == self.fence
        epoch = self.fence['turn_epoch']
        if stage == 'voice_commit':
            turn = request['turn']['transcript']
            assert self.turns.setdefault(epoch, turn) == turn
        elif stage == 'voice_advance':
            assert epoch in self.turns
            self.fence = {**self.fence, 'turn_epoch': epoch + 1}
        else:
            raise AssertionError(stage)
        if fail:
            raise ProtocolError('TIMEOUT')
        return self.fence


class TurnRecovery(unittest.IsolatedAsyncioTestCase):
    async def test_stage_recovery_does_not_replace_an_earlier_turn(self):
        for stage, committed in [('voice_advance', False), ('voice_advance', True), ('voice_commit', True)]:
            with self.subTest(stage=stage, committed=committed):
                client = VoiceFixture(stage, committed)
                load = TenantLoad('fixture', client)
                with self.assertRaises(ProtocolError) as raised:
                    await load.op('turn', 10)
                self.assertEqual(raised.exception.workflow_stage, stage)
                self.assertEqual(await load.op('turn', 11), 1)
                self.assertEqual(load.resumed_turns, 1)
                self.assertEqual(client.turns, {1: 'fixture conversation turn 10', 2: 'fixture conversation turn 11'})
                self.assertEqual(client.fence['turn_epoch'], 3)
                self.assertIsNone(load.pending_turn)


if __name__ == '__main__':
    unittest.main()

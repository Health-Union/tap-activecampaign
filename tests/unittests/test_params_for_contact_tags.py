import requests
import unittest
from unittest import mock

from tap_activecampaign.streams import ContactTags
from tap_activecampaign.client import ActiveCampaignClient


class MockResponse:
    def __init__(self, status_code, json_data):
        self.status_code = status_code
        self._json_data = json_data
        self.headers = {}
        self.content = b'...'

    def raise_for_status(self):
        if self.status_code != 200:
            raise requests.HTTPError('HTTP {}'.format(self.status_code))

    def json(self):
        return self._json_data


START_DATE = '2022-04-01T00:00:00.000000Z'
OLDER_CONTACT_UDATE = '2023-09-01T10:00:00-05:00'
NEWER_CONTACT_UDATE = '2023-09-02T10:00:00-05:00'
TAG_TIMESTAMP = '2023-08-01 00:00:00'

CONTACTS_PAGE = {
    'contacts': [
        {'id': '1', 'udate': OLDER_CONTACT_UDATE},
        {'id': '2', 'udate': NEWER_CONTACT_UDATE},
    ],
    'contactTags': [
        {
            'id': '10',
            'contact': '1',
            'tag': '5',
            'cdate': '2023-08-01T00:00:00-05:00',
            'created_timestamp': TAG_TIMESTAMP,
            'updated_timestamp': TAG_TIMESTAMP,
        },
        {
            'id': '11',
            'contact': '2',
            'tag': '6',
            'cdate': '2023-08-01T00:00:00-05:00',
            'created_timestamp': TAG_TIMESTAMP,
            'updated_timestamp': TAG_TIMESTAMP,
        },
    ],
    'meta': {'total': '2'},
}

PATCHES = (
    mock.patch('tap_activecampaign.client.ActiveCampaignClient.check_api_token'),
    mock.patch('tap_activecampaign.client.requests.Session.request'),
    mock.patch('tap_activecampaign.streams.ContactTags.process_records'),
)


class TestContactTagsParams(unittest.TestCase):

    def setUp(self):
        mocks = [p.start() for p in PATCHES]
        self.addCleanup(mock.patch.stopall)
        mock_check_token, self.mock_request, self.mock_process_records = mocks
        mock_check_token.return_value = True
        self.mock_request.return_value = MockResponse(200, CONTACTS_PAGE)
        self.mock_process_records.return_value = (None, 2)
        self.client = ActiveCampaignClient('https://www.activecampaign.com', 'dummy_token')
        self.stream = ContactTags(client=self.client)

    def _sync(self, state):
        return self.stream.sync(self.client, {}, state, START_DATE, self.stream.path,
                                [self.stream.stream_name])

    def test_params_include_contacttags_and_updated_after(self):
        """API call must include include=contactTags and filters[updated_after] params."""
        self._sync({})
        _, kwargs = self.mock_request.call_args
        params = kwargs.get('params', '')
        self.assertIn('include=contactTags', params)
        self.assertIn('filters[updated_after]={}'.format(START_DATE), params)

    def test_updated_after_uses_existing_bookmark(self):
        """filters[updated_after] must use the bookmark from state when present."""
        bookmark = '2023-07-01T00:00:00.000000Z'
        self._sync({'bookmarks': {'contact_tags': bookmark}})
        _, kwargs = self.mock_request.call_args
        self.assertIn('filters[updated_after]={}'.format(bookmark), kwargs.get('params', ''))

    def test_uses_contacts_path(self):
        """Stream must query the contacts endpoint, not /contactTags."""
        self.assertEqual(self.stream.path, 'contacts')
        self._sync({})
        _, kwargs = self.mock_request.call_args
        url = kwargs.get('url') or (self.mock_request.call_args[0][1]
                                    if self.mock_request.call_args[0] else '')
        self.assertIn('/contacts', url)
        self.assertNotIn('/contactTags', url)

    def test_emits_embedded_contact_tags_without_bookmark_filter(self):
        """All embedded tags are emitted, even ones created before the bookmark."""
        self._sync({})
        _, kwargs = self.mock_process_records.call_args
        self.assertEqual([r['id'] for r in kwargs['records']], ['10', '11'])
        self.assertIsNone(kwargs['bookmark_field'])

    def test_bookmark_uses_max_contact_udate_not_tag_timestamp(self):
        """Bookmark must advance to the max contact udate, not the tag updated_timestamp."""
        state = {}
        self._sync(state)
        self.assertEqual(state['bookmarks']['contact_tags'], NEWER_CONTACT_UDATE)

    def test_bookmark_compares_across_timezones(self):
        """Bookmark (UTC) and contact udate (-05:00) must be compared as datetimes.

        NEWER_CONTACT_UDATE is 10:00-05:00 = 15:00Z.
        A 16:00Z bookmark is later and must be kept; a 14:00Z bookmark is earlier
        and must be replaced. Plain string comparison gets both cases wrong.
        """
        state = {'bookmarks': {'contact_tags': '2023-09-02T16:00:00.000000Z'}}
        self._sync(state)
        self.assertEqual(state['bookmarks']['contact_tags'], '2023-09-02T16:00:00.000000Z')

        state = {'bookmarks': {'contact_tags': '2023-09-02T14:00:00.000000Z'}}
        self._sync(state)
        self.assertEqual(state['bookmarks']['contact_tags'], NEWER_CONTACT_UDATE)

    def test_bookmark_unchanged_when_no_contacts(self):
        """No updated contacts -> bookmark stays as is."""
        self.mock_request.return_value = MockResponse(
            200, {'contacts': [], 'contactTags': [], 'meta': {'total': '0'}})
        bookmark = '2023-07-01T00:00:00.000000Z'
        state = {'bookmarks': {'contact_tags': bookmark}}
        self._sync(state)
        self.assertEqual(state['bookmarks']['contact_tags'], bookmark)
        self.mock_process_records.assert_not_called()

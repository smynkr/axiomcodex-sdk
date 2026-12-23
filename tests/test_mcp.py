"""Run the installed distribution from an unrelated, empty working directory."""
import asyncio
import sys

from mcp import Client, StdioServerParameters
import pytest


@pytest.mark.parametrize('mode',['auto','legacy'])
def test_stdio_read_only_discovery_and_errors(tmp_path,mode):
    async def run():
        transport = StdioServerParameters(command=sys.executable,cwd=tmp_path,
            args=['-I','-m','axiomcodex.mcp','--cache',str(tmp_path/'absent')])
        async with Client(transport,mode=mode,read_timeout_seconds=15) as client:
            tools = (await client.list_tools()).tools
            assert all(t.annotations.read_only_hint and not t.annotations.open_world_hint for t in tools)
            assert {t.name for t in tools} == {'discover_datasets','describe_dataset','list_views','query_dataset',
                                              'diagnose_join','check_county_join_loss','list_conversions','convert_geography'}
            for t in tools:
                assert not {'path','url','sql','fetch','out','cache'} & t.input_schema['properties'].keys()
            result = await client.call_tool('discover_datasets',{'query':'Washington'})
            rows = result.structured_content['matches']
            assert any(r['catalog_id']=='poi-intelligence--research-us-wa' for r in rows)
            info = await client.call_tool('describe_dataset',{'dataset':'permit-signals'})
            assert not info.is_error and 'huggingface.co' in info.structured_content['source']['url']
            assert info.structured_content['next_offset']==25
            for op, args in [('describe_dataset',{'dataset':'../../outside'}),('list_views',{'dataset':'permit-signals'}),
                             ('query_dataset',{'dataset':'permit-signals','view':'permits','indicators':['issued_at'],'limit':51}),
                             ('convert_geography',{'route':'point-h3','csv_text':'latitude,longitude\n'+'1,2\n'*51})]:
                error = await client.call_tool(op,args)
                assert error.is_error and str(tmp_path) not in error.content[0].text
            result = await client.call_tool('convert_geography',{'route':'point-h3','csv_text':'latitude,longitude\n47.6062,-122.3321'})
            assert '8828d542c9fffff' in result.structured_content['csv']
            loss = await client.call_tool('check_county_join_loss',{'left':'cdc-svi-counties-2022','right':'epa-aqs-annual-monitors'})
            assert not loss.is_error and len(loss.structured_content['lost'])==50<loss.structured_content['lost_total']
            error = await client.call_tool('check_county_join_loss',{'left':'cdc-svi-counties-2022','right':'../../outside'})
            assert error.is_error
            assert not (tmp_path/'absent').exists()
    asyncio.run(run())


def test_operator_fetch_is_visible_to_the_client(tmp_path):
    async def run():
        transport = StdioServerParameters(command=sys.executable,cwd=tmp_path,
            args=['-I','-m','axiomcodex.mcp','--cache',str(tmp_path/'absent'),'--fetch'])
        async with Client(transport,read_timeout_seconds=15) as client:
            hints = {t.name:t.annotations for t in (await client.list_tools()).tools}
            downloads = {'list_views','query_dataset','diagnose_join'}
            assert {n for n,a in hints.items() if a.open_world_hint}==downloads
            assert {n for n,a in hints.items() if not a.read_only_hint}==downloads
    asyncio.run(run())

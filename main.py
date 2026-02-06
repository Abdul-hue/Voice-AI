import asyncio
import base64
import json
import sys
import websockets
import ssl
import os
from dotenv import load_dotenv
from agent_functions import FUNCTION_MAP

load_dotenv()

# Connect to the Deepgram STs websocket and allow us to communicate with the agent.
async def sts_connect():
    API_KEY = os.getenv("DEEPGRAM_API_KEY")

    if not API_KEY:
        raise Exception("DEEPGRAM_API_KEY is not Found")
    
    sts_ws = await websockets.connect(
        "wss://agent.deepgram.com/v1/agent/converse",
        subprotocols=['token', API_KEY]
    )
    return sts_ws

def load_config():
    with open("config.json", 'r') as f:
        return json.load(f)


async def handle_barge_in(decoded, twilio_ws, steamsid):
    if decoded['type'] == 'UserStartedSpeaking':
        clear_message = {
            'event': 'clear',
            'streamSid': streamsid,
        }
        await twilio_ws.send(json.dumps(clear_message))
        print('Sent clear message to Twilio...')


def execute_function_call(func_name, arguments):
    if func_name in FUNCTION_MAP:
        result = FUNCTION_MAP[func_name](**arguments)
        print(f'Function call result: {result}')
        return result
    
    else:
        result = {'error': f'Function {func_name} not found'}
        print(f'Function call error: {result}')
        return result

def create_function_call_response(func_id, func_name, result):
    return {
        'type': 'FunctionCallResponse',
        'id': func_id,
        'name': func_name,
        'content': json.dumps(result)
    }

async def handle_function_call_request(decoded, sts_ws):
    try:
        for function_call in decoded['functions']:
            func_name = function_call['name']
            func_name = function_call['id']
            arguments =  json.loads(function_call['arguments'])
            
            print(f'Function call request: {func_name} (id: {func_id}) with arguments: {arguments}')

            result = execute_function_call(func_name, arguments)
            function_result = create_function_call_response(func_id, func_name, result)
            await sts_ws.send(json.dumps(function_result))
            print(f'Sent function call response to STS: {function_result}')

    except Exception as e:
        print(f'Error handling function call request: {e}')
        error_result = create_function_call_response(
            func_id if 'func_id' in locals() else 'Unknown',
            func_name if 'func_name' in locals() else 'Unknown',
            {'error': f'Function call failed: {str(e)}'}
        )
        await sts_ws.send(json.dumps(error_result))
        print(f'Sent error function call response to STS: {error_result}')

async def handle_text_message(decoded, twilio_ws, sts_ws, steamsid):
    await handle_barge_in(decoded, twilio_ws, steamsid)
    # TODO: Handle Function calling and response generation.
    if decoded['type'] == 'FunctionCallRequest':
        await handle_function_call_request(decoded, sts_ws)


# Send audio to the agent(Deepgram).
async def sts_sender(sts_ws, audio_queue):
    print('Starting STS sender')

    while True:
        chunk = await audio_queue.get()
        await sts_ws.send(chunk)
        print('Sent audiochunk to STS(Deepgram)')


async def sts_receiver(sts_ws, twilio_ws, steamsid_queue):   
    print('Starting STS receiver')

    streamsid = await steamsid_queue.get()
    print(f'Received stream SID: {streamsid}')
    
    async for message in sts_ws:
        if type(message) is str:
            print(f'Received message from STS(Deepgram): {message}')
            decoded = json.loads(message)
            await handle_text_message(decoded, twilio_ws, sts_ws, streamsid)
            continue

        raw_mulaw = message
        media_message = {
            'event': 'media',
            'streamSid': streamsid,
            'media': {
                'payload': base64.b64encode(raw_mulaw).decode('ascii'),
            }
        }
        await twilio_ws.send(json.dumps(media_message)) # Send the media message to the Twilio websocket.

# Receive audio from the user and add it to the audio queue. and process it in chunks and in deepgram sts format.
async def twilio_receiver(twilio_ws, audio_queue, streamsid_queue):
    BUFFER_SIZE = 20*160
    inbuffer = bytearray(b'')
     
    async for message in twilio_ws:
        try:
            data = json.loads(message)
            event = data['event']
            
            if event == 'start':
                print('Starting audio stream. Getting the steam SID')
                start = data['start']
                streamsid = start['streamSid']
                streamsid_queue.put_nowait(streamsid)

            elif event == 'connected':
                continue

            elif event == 'media':
                
                media = data['media']
                chunk = base64.b64decode(media['payload'])
                if media['track'] == 'inbound':
                    inbuffer.extend(chunk)

            elif event == 'stop':
                print('Audio stream stopped')
                break


            while len(inbuffer) >= BUFFER_SIZE:
                chunk = inbuffer[:BUFFER_SIZE]
                audio_queue.put_nowait(chunk)
                inbuffer = inbuffer[BUFFER_SIZE:]
        
        except:
            break

# Handle the Twilio websocket and route calls to the appropriate handler.
async def twilio_handler(twilio_ws):
    audio_queue =  asyncio.Queue()
    streamsid_queue = asyncio.Queue()

    # Connect to the Deepgram STS websocket and allow us to communicate with the agent.
    sts_ws = await sts_connect()
    try: 
        config_message = load_config()
        await sts_ws.send(json.dumps(config_message))

        # Wait for the STS websocket to be closed and handle the sender and receiver tasks. 
        # STS sender will send audio to the agent and STS receiver will receive messages from the agent. 
        # Twilio receiver will receive messages from the user and twilio sender will send audio to the user.
        await asyncio.wait(
            [
                asyncio.ensure_future(sts_sender(sts_ws, audio_queue)),
                asyncio.ensure_future(sts_receiver(sts_ws, twilio_ws, streamsid_queue)),
                asyncio.ensure_future(twilio_receiver(twilio_ws, audio_queue, streamsid_queue)),

            ]
        )

        await twilio_ws.close()
    finally:
        await sts_ws.close()



async def main():
    async with websockets.serve(twilio_handler, "localhost", 5000):
        print('Server started on port 5000')
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
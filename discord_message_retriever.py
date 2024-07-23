# -*- coding: utf-8 -*-
import requests
import datetime
import os, errno
import time
import sys
import re
import json
import queue
import signal
import threading
from alive_progress import alive_bar

#REDACTED //dm-a
#REDACTED //dm-b
#600000000000000012 //dm-c
#600000000000000013 //channel-a
#600000000000000014 //channel-b

AUTH_TOKEN = "REDACTED"

DISCORD_API_ENDPOINT = "https://discord.com/api/v9/"

#dont change
DISCORD_EPOCH = 1420070400000
MSG_LIMIT = 100
ALL_LINES = []
REQ_SESSION = requests.Session()
ILLEGAL_CHARS = ["<",">",":","\"","/","\\","|","?", "*", "〡", "·"]

# general headers for downloading shiz
headers =\
{
	'accept-encoding': 'gzip, deflate',
	'accept-language': 'en-US',
	'authorization': AUTH_TOKEN,
	'accept': '*/*',
	'authority': 'discord.com',
	'user-agent': 'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) discord/1.0.9007 Chrome/91.0.4472.164 Electron/13.6.6 Safari/537.36',
}

def sleep_small():
	time.sleep(1)

def signal_handler(sig, frame):
	print("Exiting because of CTRL-C")
	sys.exit(0)
	
def sanitise_string(text): #removes all characters that are illegal in windows filenames
	#https://stackoverflow.com/questions/3939361/remove-specific-characters-from-a-string-in-python
	return strip_emoji_from_string(text).translate({ord(c): None for c in ILLEGAL_CHARS})

def strip_emoji_from_string(text):#returns a string with emojis removed
	emoji_pattern = re.compile("["
						   u"\U0001F600-\U0001F64F"  # emoticons
						   u"\U0001F300-\U0001F5FF"  # symbols & pictographs
						   u"\U0001F680-\U0001F6FF"  # transport & map symbols
						   u"\U0001F1E0-\U0001F1FF"  # flags (iOS)
						   u"\U00002702-\U000027B0"
						   u"\U000024C2-\U0001F251"
						   "]+", flags=re.UNICODE)
	return emoji_pattern.sub(r'', text)

def parse_jsonmsg_to_text(jsonmsg, channelName): #this may remove some useful data, such as user id
	timestamp 		= ((int(jsonmsg["id"]) >> 22) + DISCORD_EPOCH) / 1000
	timestamphuman 	= datetime.datetime.fromtimestamp(timestamp, datetime.timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
	author 			= jsonmsg["author"]["username"].replace(" ", "")
	discriminator 	= jsonmsg["author"]["discriminator"]
	authorID 		= jsonmsg["author"]["id"]
	content 		= jsonmsg["content"]
	msgID			= jsonmsg["id"]
	
	for attachment in jsonmsg["attachments"]:
		if not content:
			content += "{} ".format(attachment["url"])
		else:
			content += " {}".format(attachment["url"])
		
	formatted = "[{} UTC] #{} <{}> {}#{}: {}".format(timestamphuman, channelName, authorID, author, discriminator, content)
	return formatted
	
def removeFile(filename):
	try:
		os.remove(filename)
	except OSError as e:
		if e.errno != errno.ENOENT:
			raise

def getChannels(guild_id): #returns list of channel ids
	guildReq = REQ_SESSION.get("{}/guilds/{}/channels".format(DISCORD_API_ENDPOINT, guild_id), headers=headers)
	if guildReq.status_code != 200:
		print("STATUS RESPONSE FOR GET CHANNELS - {0}, {1}".format(guildReq.status_code, guildReq.text))
		sleep_small()
		return None

	jResponse = guildReq.json()

	return [channel["id"] for channel in jResponse]

def getMessageCountOfChannel(channel_id, channel_type, guild_id=None):
	if channel_type == "DM":
		countReq = REQ_SESSION.get("{}/channels/{}/messages/search?max_id=1999999992378852352"
									.format(DISCORD_API_ENDPOINT, channel_id), headers=headers)
	else:
		countReq = REQ_SESSION.get("{}/guilds/{}/messages/search?channel_id={}&include_nsfw=true"
									.format(DISCORD_API_ENDPOINT, guild_id, channel_id), headers=headers)
	if countReq.status_code != 200:
		print("STATUS RESPONSE FOR MESSAGE COUNT - {0}, {1}".format(countReq.status_code, countReq.text))
		sleep_small()
		return None
	
	return countReq.json()['total_results']

def getFirstMessageOfChannel(channel_id): #trick
	firstMessages = REQ_SESSION.get("{}/channels/{}/messages?after={}&limit=100".format(DISCORD_API_ENDPOINT, channel_id, int(channel_id)-1), headers=headers)
	if firstMessages.status_code != 200:
		print("STATUS RESPONSE FOR FIRST MESSAGE - {0}, {1}".format(firstMessages.status_code, firstMessages.text))
		sleep_small()
		return None

	if len(firstMessages.json()) > 2:
		return int(firstMessages.json()[-1]["id"]) - 1
	else:
		return None

def get_guild_id_from_channel_id(channel_id):
	chanReq = REQ_SESSION.get("{}/channels/{}".format(DISCORD_API_ENDPOINT, channel_id), headers=headers)
	if chanReq.status_code != 200:
		print("STATUS RESPONSE FOR GET CHANNEL - {0}, {1}".format(chanReq.status_code, chanReq.text))
		sleep_small()
		return None

	jResponse = chanReq.json()
	return jResponse["guild_id"]
	
def getGuildName(guild_id):
	guildReq = REQ_SESSION.get("{}/guilds/{}".format(DISCORD_API_ENDPOINT, guild_id), headers=headers)
	if guildReq.status_code != 200:
		print("STATUS RESPONSE FOR GET GUILD - {0}, {1}".format(guildReq.status_code, guildReq.text))
		sleep_small()
		return None

	jResponse = guildReq.json()

	return jResponse["name"]

def getChannelName(channel_id): #returns name of channel given ID
	channelReq = REQ_SESSION.get("{}/channels/{}".format(DISCORD_API_ENDPOINT, channel_id), headers=headers)
	if channelReq.status_code != 200:
		print("STATUS RESPONSE FOR CHANNEL NAME - {0}, {1}".format(channelReq.status_code, channelReq.text))
		sleep_small()
		return None

	if "name" not in channelReq.json(): #channel is a DM channel (could be group)
		print("Channel is a DM channel?")
		return (channelReq.json()["recipients"][0]['username'], 1)
	else:
		print("Channel is a normal channel")
		return (channelReq.json()["name"], 0)

def writeWorker(channel_or_guild_id, logname, extension):
	clean_name 			= sanitise_string(logname)
	utcnow_timestamp 	= datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d_%H_%M_%S")
	while True:
		try:
			msgToWrite = writeQueue.get()
			with open("discord_log_{}_{}_{}.{}".format(channel_or_guild_id, clean_name, utcnow_timestamp, extension), "a+", encoding="utf-8") as outFile:
				outFile.write("{}\n".format(msgToWrite))
		except Exception as e:
			print(f"Error in write worker! {e}")
		finally:
			writeQueue.task_done()
		
#gets ALL messages within a given channel, 
#appends messages to ALL_LINES global, jsonFormat is bool whether format is json
#globalAppend is bool whether to append to ALL_LINES (for guilds)
def fetchMessages(channel_id, jsonFormat, globalAppend=False):
	firstMessageID = getFirstMessageOfChannel(channel_id)
	if not firstMessageID:
		print("Couldn't get first message of channel {}".format(channel_id))
		return
	
	channelName, DM = getChannelName(channel_id)

	if DM == 1:
		totalMessageCount 	= getMessageCountOfChannel(channel_id, "DM")
	else:
		guild_id 			= get_guild_id_from_channel_id(channel_id)
		totalMessageCount 	= getMessageCountOfChannel(channel_id, "channel", guild_id)
		if not totalMessageCount:
			print("Couldn't get message count of channel, has Discord indexed the channel yet?")
			return

	final_msg_id = firstMessageID
	
	total_processed = 0
	with alive_bar(total=totalMessageCount, manual=True) as bar:
		while True:
			is_chunk_complete = False
			
			while not is_chunk_complete:
				try:
					msgblockReq = REQ_SESSION.get("{}/channels/{}/messages?after={}&limit={}".format(DISCORD_API_ENDPOINT, channel_id, final_msg_id, MSG_LIMIT), headers=headers)
					msgblockReq.raise_for_status()
					
					is_chunk_complete = True
				except Exception as e:
					if msgblockReq.status_code == 429:
						delay = msgblockReq.headers.get("Retry-After")
						if delay:
							time.sleep(float(delay))
						else:
							sleep_small()
					else:
						with open("errorLog.log", "a+", encoding="utf-8") as errorLogFile:
							errorLogFile.write(f"Error grabbing block after {final_msg_id}, {e}\n")
				finally:
					# enable this if you are on a server connection
					# time.sleep(0.25)
					pass
							
			jsonmsg = msgblockReq.json()

			# reached the end of the channel, no more messages
			if len(jsonmsg) == 0:
				break

			jsonmsg.reverse() #discord gives us the lines from recent-old, so we reverse them

			# Set bar pos
			total_processed += len(jsonmsg)
			if total_processed > totalMessageCount:
				total_processed = totalMessageCount

			bar(total_processed / totalMessageCount)

			if jsonFormat:
				for message in jsonmsg:
						writeQueue.put(json.dumps(message))
						final_msg_id = message["id"]
			else:
				# we want text format
				# parse each message one by one
				for message in jsonmsg:
					formatted = parse_jsonmsg_to_text(message, channelName) #parse it into a text format
					if globalAppend:
						ALL_LINES.append(formatted.replace("\n"," ").strip())
					else:
						writeQueue.put(formatted.replace("\n"," ").strip())

					final_msg_id = message["id"]
				
if __name__ == "__main__":
	signal.signal(signal.SIGINT, signal_handler)
	
	if len(sys.argv) < 4:
		print("Incorrect usage! Usage discord_message_retriever.py [channel/guild ID] [format(json/txt)] [ID type(guild/channel/dm]")
		sys.exit(1)
	
	print(sys.argv)
	
	id_type = sys.argv[3].lower()

	is_single_channel = False
	is_json_format = False
	FILE_EXTENSION = "txt"
	CHANNEL_OR_GUILD_ID = sys.argv[1]

	if sys.argv[2].lower() == "json":
		is_json_format = True
		FILE_EXTENSION = "json"

	if id_type == "guild":
		GUILD_NAME 		= getGuildName(CHANNEL_OR_GUILD_ID)
		CHANNEL_IDS 	= getChannels(CHANNEL_OR_GUILD_ID)
	elif id_type == "channel" or id_type == "dm":
		# we have a single channel (could be DM)
		CHANNEL_IDS 	= [CHANNEL_OR_GUILD_ID]
		GUILD_NAME, DM 	= getChannelName(CHANNEL_OR_GUILD_ID)
		if DM:
			GUILD_NAME += "DM"
			
		is_single_channel = True
	else:
		print("Invalid channel type (guild or channel or dm")
		sys.exit(1)
	
	writeQueue = queue.Queue()	#create queue to write messages to
	t = threading.Thread(target=writeWorker, args=[CHANNEL_OR_GUILD_ID, GUILD_NAME, FILE_EXTENSION])
	t.daemon = True
	t.start()

	if len(CHANNEL_IDS) > 1:  #scraping a guild
		for channel_id in CHANNEL_IDS:
			fetchMessages(channel_id, is_json_format, True)
			
		sortedArray = ALL_LINES

		print("Sorting...")
		if not is_json_format:
			#(sorts lines by datetime string)
			ALL_LINES.sort(key=lambda x: datetime.datetime.strptime(x.split(']')[0], "[%Y-%m-%d %H:%M:%S UTC"), reverse=False)
		else:
			#sort lines by ID (snowflake)
			ALL_LINES.sort(key=lambda k: k.get('id', 0), reverse=False)
			
		print("Sorted")

		if is_single_channel:
			GUILD_NAME += "CHANNEL"
		GUILD_NAME = GUILD_NAME.replace(" ", "_")
		GUILD_NAME = sanitise_string(GUILD_NAME)

		try:
			utcnow_timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d_%H_%M_%S")
			with open("discordLog_{}_{}_{}.{}".format(CHANNEL_OR_GUILD_ID, GUILD_NAME, utcnow_timestamp, FILE_EXTENSION), "a+", encoding="utf-8") as outFile:
				for line in sortedArray:
					outFile.write("{}\n".format(line))
		except Exception as e:
			print("Error writing to file ", e)
			print("Dumping instead")
			with open("discordLog_{}_{}".format(CHANNEL_OR_GUILD_ID, FILE_EXTENSION), "a+", encoding="utf-8") as outFile:
				for line in sortedArray:
					outFile.write("{}\n".format(line))
	else: #only a single channel/DM
		for channel_id in CHANNEL_IDS:
			if is_json_format:
				fetchMessages(channel_id, is_json_format, False)
			else:
				fetchMessages(channel_id, is_json_format, False)

	writeQueue.join()
	print("Work complete!")
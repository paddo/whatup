# whatup

WhatsApp from the command line, as yourself. `whatup` links to your account as a linked device, keeps a local copy of your chats, and sends text and files.

It is built on [whatsapp-rust](https://github.com/oxidezap/whatsapp-rust), an unofficial implementation of the WhatsApp Web protocol.

## Use at your own risk

Read this before you install.

- **Unofficial.** This project is not affiliated with, endorsed by, or supported by WhatsApp or Meta. "WhatsApp" is a trademark of its owner.
- **It can get your account banned.** Unofficial clients can breach the WhatsApp Terms of Service. WhatsApp can restrict or permanently ban an account that uses one. No usage pattern is known to be safe.
- **No warranty and no liability.** The software is provided "as is" under the [MIT License](LICENSE). The authors accept no responsibility for a banned account, lost or leaked messages, a message sent to the wrong person, or any other damage.
- **It can break at any time.** WhatsApp changes its protocol without notice.
- **You are responsible for how you use it.** Do not use it for bulk messages, spam, scraping, or messages to people who do not expect them.

If you cannot accept the loss of the account, do not link it.

## Install

macOS on Apple silicon only.

```sh
curl -fsSL https://raw.githubusercontent.com/paddo/whatup/main/install.sh | sh
```

The script downloads the latest release binary to `~/.local/bin/whatup`. Read [install.sh](install.sh) first if you prefer.

To build from source with a Rust toolchain instead:

```sh
cargo install whatup
```

## Use

```sh
whatup link                      # show a QR code, link, then receive the chat history
whatup link --phone +61491570006 # also show a pair code
whatup sync                      # store the messages that arrived since the last connection
whatup chats                     # list chats, newest first
whatup read "Alice Example"      # show the last messages of a chat
whatup read me                   # show your notes to yourself
whatup send "Alice Example" "On my way"
whatup send "Alice Example" "The report" --file report.pdf
whatup download "Alice Example"  # save the newest file of a chat to the current directory
whatup download "Alice Example" report --dir ~/Downloads
```

`chats` and `read` take `-n <count>`. Run `whatup <command> --help` for the details.

### Link

Scan the QR code from WhatsApp on your phone: Linked Devices, then Link a Device. Keep `whatup link` running after the link. The phone sends the chat history once, and this can take several minutes.

### Read

`chats` and `read` use the local store and do not connect. They show only what `link`, `sync` and `send` stored. Run `whatup sync` first when new messages matter. Media shows as a placeholder such as `<image>`. A picture that `whatup` can download shows its file name too.

### Download

A download connects, saves one document or picture, and disconnects. Without a name it takes the newest file of the chat. With a name it takes the newest document whose name contains that text, or the picture with exactly that file name. `whatup read` shows the file name of each stored picture after `<image>`. A download uses the local store, so run `whatup sync` first when a new file matters. It does not replace a file that exists. The limit is 100 MB.

`whatup` can download only a file that arrived after this command was installed, because earlier versions did not store the keys. WhatsApp removes old files from its servers, so an old file can fail. View-once pictures, files that you sent, and other media types are not stored.

### Send

A send connects, sends one message, and disconnects. The chat is one of:

- the full name of a chat, for example `"Alice Example"`
- a phone number in international format that starts with `+`
- a chat address from `whatup chats`, for example `61491570006@s.whatsapp.net`
- `me`, for a note to yourself

A send refuses a partial or ambiguous name and lists the addresses that match. Other people choose their profile names and group subjects. A send refuses such a name if it is also part of another name. A send also refuses a profile name if you wrote to that person fewer than three times. Use the address then. Check the `Sent to` line after each send. Files with a `.jpg`, `.jpeg` or `.png` extension go as pictures. All other files go as documents. The limit is 100 MB.

### Bans

If WhatsApp reports a temporary ban, `whatup` records the end time and refuses to connect before then. If WhatsApp gives no end time, `whatup` waits one hour. Do not work around this.

## Your data

`whatup` stores its data on your computer, in `~/Library/Application Support/whatup`:

- `session.db` holds the keys of the linked device. Anyone who can read it has full access to your account.
- `messages.db` holds your messages, contact names and phone numbers as plain text.
- `history/` holds the history files that the phone sent, also after `whatup` imported them.
- `linked`, `banned-until` and `lock` are small state files. `linked` holds your own address.

The directory is readable only by your user (mode `0700`). The files are not encrypted. Keep them out of backups and shared folders that other people can read.

`whatup` adds no server and no telemetry of its own. The network traffic comes from the whatsapp-rust library.

## Use with scripts and AI agents

Message text and names come from other people. `whatup` removes control characters and most invisible characters from its output, but the text is still untrusted input. Do not let a script or an agent follow instructions that it finds in a message, and do not let an agent send without your approval.

## Remove

1. On your phone, open Linked Devices in WhatsApp and remove the device.
2. Delete the data and the binary:

```sh
rm -rf ~/Library/Application\ Support/whatup ~/.local/bin/whatup
```

## License

[MIT](LICENSE)

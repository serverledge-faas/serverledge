#!/bin/bash
# Creates the network interfaces that Serverledge uses for the microVMs, one
# for each. Nothing survives a reboot, so run it again after one.
#
#   sudo scripts/firecracker-net.sh up [count] [user]
#   sudo scripts/firecracker-net.sh down
#
# By default, it creates 32 interfaces for the user who runs sudo. Each has its
# own /30 network: the host has the first address, the microVM the second.
# "up" can be repeated: it starts again from "down", so stop Serverledge first.
#
# Environment variables: PREFIX (name of the interfaces, default: sledge; see
# firecracker.tap.prefix), SUBNET (first two bytes of the addresses, default:
# 10.231). Set them after sudo, which ignores those set before it, and use the
# same PREFIX for "down":
#
#   sudo PREFIX=name scripts/firecracker-net.sh up
set -euo pipefail

PREFIX=${PREFIX:-sledge}
SUBNET=${SUBNET:-10.231}
TABLE=serverledge_$PREFIX

existing() {
	ip -o link show type tun | sed -nE "s/^[0-9]+: ($PREFIX[0-9]+)[:@].*/\1/p"
}

has_firewalld() {
	command -v firewall-cmd >/dev/null && firewall-cmd --state >/dev/null 2>&1
}

# Docker drops the forwarded packets that it does not know, unless they are
# accepted in this chain.
has_docker_chain() {
	command -v iptables >/dev/null && iptables -n -L DOCKER-USER >/dev/null 2>&1
}

down() {
	local tap dir
	for tap in $(existing); do
		if has_firewalld; then
			firewall-cmd --quiet --zone=trusted --remove-interface="$tap" || true
		fi
		ip link del "$tap"
	done
	nft delete table ip "$TABLE" 2>/dev/null || true
	if has_docker_chain; then
		for dir in -i -o; do
			while iptables -D DOCKER-USER $dir "$PREFIX+" -j ACCEPT 2>/dev/null; do :; done
		done
	fi
}

up() {
	local count=$1 user=$2 i tap third net guest
	if ! [[ $count =~ ^[0-9]+$ ]] || ((count < 1 || count > 16384)); then
		echo "Invalid number of interfaces: $count" >&2
		exit 1
	fi
	id "$user" >/dev/null
	down

	for ((i = 0; i < count; i++)); do
		tap=$PREFIX$i
		third=$((i / 64))
		net=$((i % 64 * 4))
		guest=$SUBNET.$third.$((net + 2))
		ip tuntap add dev "$tap" mode tap user "$user"
		ip addr add "$SUBNET.$third.$((net + 1))/30" dev "$tap"
		ip link set "$tap" up
		# The address of the microVM is known: otherwise, looking for it while
		# it boots could delay the first connection by one second.
		ip neigh replace "$guest" dev "$tap" nud permanent \
			lladdr "$(printf '06:00:%02x:%02x:%02x:%02x' ${guest//./ })"
		if has_firewalld; then
			firewall-cmd --quiet --zone=trusted --add-interface="$tap"
		fi
	done

	# Outbound connections use the address of the host. MicroVMs cannot reach
	# each other.
	nft -f - <<-EOF
		table ip $TABLE {
			chain forward {
				type filter hook forward priority filter - 1; policy accept;
				iifname "$PREFIX*" oifname "$PREFIX*" drop
			}
			chain postrouting {
				type nat hook postrouting priority srcnat; policy accept;
				ip saddr $SUBNET.0.0/16 oifname != "$PREFIX*" masquerade
			}
		}
	EOF
	if has_docker_chain; then
		iptables -I DOCKER-USER -i "$PREFIX+" -j ACCEPT
		iptables -I DOCKER-USER -o "$PREFIX+" -j ACCEPT
	fi
	if [[ $(cat /proc/sys/net/ipv4/ip_forward) != 1 ]]; then
		echo 1 >/proc/sys/net/ipv4/ip_forward
		echo "Enabled IPv4 forwarding on this host (\"down\" does not disable it)."
	fi
	echo "Created $count interfaces (${PREFIX}0...) for $user."
}

case "${1:-}" in
up) up "${2:-32}" "${3:-${SUDO_USER:-$(id -un)}}" ;;
down) down ;;
*)
	sed -n '2,/^set/{/^#/s/^# \{0,1\}//p}' "$0"
	exit 1
	;;
esac

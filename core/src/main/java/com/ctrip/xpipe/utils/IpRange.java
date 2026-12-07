package com.ctrip.xpipe.utils;

import com.google.common.net.InetAddresses;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Objects;

/**
 * A CIDR network range, e.g. 10.0.196.0/22. Supports both IPv4 and IPv6.
 *
 * @author lilj
 */
public class IpRange {

    private final byte[] network;

    private final int prefixLength;

    private final String cidr;

    public IpRange(String ip, int prefixLength) {
        InetAddress address = InetAddresses.forString(ip);
        byte[] bytes = address.getAddress();
        if (prefixLength < 0 || prefixLength > bytes.length * 8) {
            throw new IllegalArgumentException("invalid prefix length " + prefixLength + " for " + ip);
        }
        this.network = mask(bytes, prefixLength);
        this.prefixLength = prefixLength;
        this.cidr = toAddrString(network) + "/" + prefixLength;
    }

    private static String toAddrString(byte[] address) {
        try {
            return InetAddresses.toAddrString(InetAddress.getByAddress(address));
        } catch (UnknownHostException e) {
            // only thrown for illegal length, which cannot happen for bytes from a real InetAddress
            throw new IllegalStateException(e);
        }
    }

    public static IpRange parse(String cidr) {
        if (cidr == null) throw new IllegalArgumentException("cidr null");
        String[] parts = cidr.trim().split("/");
        if (parts.length != 2) throw new IllegalArgumentException("invalid cidr " + cidr);
        return new IpRange(parts[0], Integer.parseInt(parts[1]));
    }

    public boolean contains(String ip) {
        if (ip == null || !InetAddresses.isInetAddress(ip)) return false;
        byte[] bytes = InetAddresses.forString(ip).getAddress();
        if (bytes.length != network.length) return false;
        return Arrays.equals(network, mask(bytes, prefixLength));
    }

    public int getPrefixLength() {
        return prefixLength;
    }

    private static byte[] mask(byte[] address, int prefixLength) {
        byte[] result = new byte[address.length];
        int fullBytes = prefixLength / 8;
        int remainBits = prefixLength % 8;
        System.arraycopy(address, 0, result, 0, fullBytes);
        if (remainBits > 0) {
            result[fullBytes] = (byte) (address[fullBytes] & (0xFF << (8 - remainBits)));
        }
        return result;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof IpRange)) return false;
        return cidr.equals(((IpRange) o).cidr);
    }

    @Override
    public int hashCode() {
        return Objects.hash(cidr);
    }

    @Override
    public String toString() {
        return cidr;
    }
}

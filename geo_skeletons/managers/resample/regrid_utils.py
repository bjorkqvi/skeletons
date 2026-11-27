def data_close_to_wrapping_180(lon, dlon):
    if 180-lon[-1] > 5*dlon:
        return False
    if lon[0]-(-180) > 5*dlon:
        return False
    return True

def data_doesnt_cover_request(x,y, xq,yq):
    return min(xq) < min(x) or max(xq) > max(x) or min(yq) < min(y) or max(yq) > max(y)
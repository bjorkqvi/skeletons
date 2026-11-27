from ... import logger 

def xr_regrid_gridded_to_gridded(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if not data.is_gridded():
        raise Exception('Input data needs to be gridded!')

    if not new_data.is_gridded():
        raise Exception('Requested grid needs to be gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data

    if data.core.is_projected():
        x_target = new_data.xgrid(crs=data.proj.crs())
        y_target = new_data.ygrid(crs=data.proj.crs())
    else:
        x_target = new_data.longrid()
        y_target = new_data.latgrid()

    # x_expanded = False
    # if data_doesnt_cover_request(x,y,xq,yq) and not data.core.is_projected():
    #     if data_close_to_wrapping_180(x, data.dlon()):
    #         if logger.is_verbose(verbose):
    #             logger.log.info("Data doesn't cover requested area. Trying to see if it is a +-180 longitude wrapping issue...")
    #         x = np.concatenate(([x[-1]-360], x, [x[0]+360]))
    #         x_expanded = True

    if logger.is_verbose(verbose):
        if mask_nan is not None:
            logger.log.info(f"Replacing nan values with {mask_nan}")

    for var_name in data.core.data_vars('all'):
        da = data.get(var_name, strict=True, data_array=True)
        if da is not None:
            
            query = {data.core.x_str: (("y", "x"), x_target), data.core.y_str:(("y", "x"), y_target)}
            
            da_i = da.interp(**query, method=method)
            if mask_nan is not None:
                da_i = da_i.fillna(mask_nan)
            new_data.set(var_name, da_i.data)

    return new_data

def xr_regrid_gridded_to_point(data, new_grid, new_data, verbose, method: str='nearest', drop_nan: bool=False, mask_nan: float=None,**kwargs):
    """Regrids gridded data using RegularGridInterpolator, which is faster than griddata"""
    
    if not data.is_gridded():
        raise Exception('Input data needs to be gridded!')

    if new_data.is_gridded():
        raise Exception('Requested grid needs to be not gridded!')
    
    if logger.is_verbose(verbose):
        logger.log.info(f"Using method '{method}'")
    
    if drop_nan:
        pass
        #if logger.is_verbose(verbose):
        #    logger.log.info(f'Cannot drop nans and keep data gridded. Redirecting interpolation to {xr_regrid_point_data}')
        #new_data = xr_regrid_point_data(data, new_grid, new_data, verbose, method=method, drop_nan=drop_nan, mask_nan=mask_nan,**kwargs)
        #return new_data

    if data.core.is_projected():
        x_target, y_target = new_data.xy(crs=data.proj.crs())
    else:
        x_target, y_target = new_data.lonlat()

    # x_expanded = False
    # if data_doesnt_cover_request(x,y,xq,yq) and not data.core.is_projected():
    #     if data_close_to_wrapping_180(x, data.dlon()):
    #         if logger.is_verbose(verbose):
    #             logger.log.info("Data doesn't cover requested area. Trying to see if it is a +-180 longitude wrapping issue...")
    #         x = np.concatenate(([x[-1]-360], x, [x[0]+360]))
    #         x_expanded = True

    if logger.is_verbose(verbose):
        if mask_nan is not None:
            logger.log.info(f"Replacing nan values with {mask_nan}")

    for var_name in data.core.data_vars('all'):
        da = data.get(var_name, strict=True, data_array=True)
        if da is not None:
            
            query = {data.core.x_str: ("inds", x_target), data.core.y_str:("inds", y_target)}
            
            da_i = da.interp(**query, method=method)
            if mask_nan is not None:
                da_i = da_i.fillna(mask_nan)
            new_data.set(var_name, da_i.data)

    return new_data



xr_regridders = {'gridded_to_gridded': xr_regrid_gridded_to_gridded,'gridded_to_point': xr_regrid_gridded_to_point, 'available': True, 'installation': 'Native (default)', 'options': 'drop_nan: bool, mask_nan: float'}